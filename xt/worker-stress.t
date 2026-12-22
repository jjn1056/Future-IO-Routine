use v5.24;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Channel;
use Future::IO::Routine;
use POSIX qw(WNOHANG);
use Scalar::Util qw(weaken);

# Run from the checkout with FIO_TEST_BACKEND=UV prove -lv xt/worker-stress.t
my $count = $ENV{FIO_STRESS_COUNT} // 1_000;
die "Expected at least four launches\n" unless $count =~ /^\d+$/ && $count >= 4;
local $SIG{ALRM} = sub { die "worker stress test timed out\n" };
alarm 300;

sub descriptors {
    for my $dir ('/proc/self/fd', '/dev/fd') {
        opendir(my $dh, $dir) or next;
        return scalar grep { /^\d+$/ } readdir $dh;
    }
    return undef;
}

my (%used, $baseline);
for my $i (1..$count) {
    my ($in, $out) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$in], channels_out => [$out],
        code => sub {
            my ($input, $output) = @_;
            my $request = $input->recv;
            $output->send($request) if defined $request;
            return 0;
        },
    );
    my $pid = $r->_session->{pid};
    ++$used{fileno $out->{fh}};
    my @refs = ($r, $in, $out, $r->_session);
    weaken $_ for @refs;
    my $reply = $out->recv;
    if ($i % 2) {
        $reply->cancel;
        weaken $reply;
        die "retained cancelled receiver at $i" if defined $reply;
        $out->close;
    }
    else {
        $in->send([$i])->get;
    }
    my $stop = $r->stop;
    for my $method (qw(result_future stop)) {
        my $cancelled = $r->$method;
        $cancelled->cancel;
        weaken $cancelled;
        die "retained $method observer at $i" if defined $cancelled;
    }
    undef $r;
    undef $in;
    undef $out;
    $stop->get;
    die "wrong reply at $i" if $reply && $reply->get->[0] != $i;
    die "unreaped child at $i" unless waitpid($pid, WNOHANG) == -1;
    die "retained worker at $i" if grep { defined } @refs;
    $baseline = descriptors() if $i == 2;
    if (defined $baseline && ($i % 50 == 0 || $i == $count)) {
        my $now = descriptors();
        die "descriptor growth at $i ($baseline to $now)" if $now > $baseline;
    }
}
alarm 0;
my $final = descriptors();
pass "$count workers reaped and cancelled observers released";
ok scalar(keys %used) < $count, 'output descriptor numbers reused';
note "Open descriptors after warmup and at end: $baseline, $final" if defined $baseline;
done_testing;
