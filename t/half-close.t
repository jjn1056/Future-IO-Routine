use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Errno qw(EINTR);
use Scalar::Util qw(weaken);
use Future::IO::Channel;
use Future::IO::Routine;

local $SIG{ALRM} = sub { die "half-close test timed out\n" };
alarm 20;

subtest 'finish flushes the last send before EOF and preserves output' => sub {
    pipe(my $gate, my $release) or die "pipe: $!";
    my ($input, $output) = map { Future::IO::Channel->new(codec => 'Storable') } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        keep_fds => [$gate],
        code => sub {
            my ($in, $out) = @_;
            my $n;
            do { $n = sysread($gate, my $byte, 1) } while !defined($n) && $! == EINTR;
            die "missing gate\n" unless $n;
            die "short input\n" unless $in->recv->[0] eq 'x' x 2_097_152;
            die "extra input\n" if defined $in->recv;
            do { $n = sysread($gate, my $byte, 1) } while !defined($n) && $! == EINTR;
            die "missing release\n" unless $n;
            $out->send([0]);
            $out->send(['']);
            return 0;
        },
    );
    close $gate or die "close: $!";
    my $send = $input->send(['x' x 2_097_152]);
    my $finish = $input->close;
    my $exit = $r->result_future;
    ok !$send->is_ready && !$finish->is_ready && !$exit->is_ready, 'gated write still pending';
    my $second = $r->result_future;
    my $late = $r->result_future;
    $second->on_done(sub { $late->cancel });
    $finish->cancel;
    $exit->cancel;
    ok $finish->is_cancelled && $exit->is_cancelled, 'cancelled both observers';
    for my $method (qw(close result_future)) {
        my @weak;
        for (1..100) {
            my $observer = $method eq 'close' ? $input->close : $r->result_future;
            push @weak, $observer;
            weaken $weak[-1];
            $observer->cancel;
        }
        is scalar(grep { defined } @weak), 0, "$method releases cancelled observers while pending";
    }
    is (($input->send([0])->failure)[1], 'stopped', 'input closed');
    syswrite($release, 'x') or die "release: $!";
    is [$input->close->get], [], 'half-close flushed';
    is [$send->get], [], 'accepted write complete';
    is [$input->close->get], [], 'repeat after close';
    ok !$second->is_ready, 'finish did not wait for child exit';
    syswrite($release, 'x') or die "release: $!";
    is [$second->get], [0], 'independent exit observer';
    ok $late->is_cancelled, 'an earlier observer cancelled a later one during delivery';
    is [$output->recv->get, $output->recv->get], [[0], ['']], 'two replies after EOF';
    is (($output->recv->await->failure)[1], 'eof', 'reply stream ended');
};

subtest 'output EOF can precede exit' => sub {
    my ($input, $output) = map { Future::IO::Channel->new(codec => 'Storable') } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            close $out->{fh} or die "close: $!";
            die "unexpected data\n" if defined $in->recv;
        },
    );
    my $exit = $r->result_future;
    is [map { ($output->recv->await->failure)[1] } 1..2], [qw(eof eof)], 'EOF while child awaits input';
    ok !$exit->is_ready, 'worker still alive';
    is [$input->close->get, $exit->get], [0], 'input EOF released worker';
};

alarm 0;
done_testing;
