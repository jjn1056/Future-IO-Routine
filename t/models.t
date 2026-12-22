use strict;
use warnings;
use Test2::V0;
use Cwd qw(abs_path getcwd);
use File::Temp qw(tempdir tempfile);
use POSIX ();
use lib 't/lib';
use Driver;
use Future::IO::Routine;
use Future::IO::Channel;

local $SIG{ALRM} = sub { die "model tests timed out\n" };
alarm 30;

my $module = 'RoutineFixture';
my $dir = tempdir(CLEANUP => 1);
my $sereal = eval { Future::IO::Channel->new(codec => 'Sereal'); 1 };

# Keep TAP on the original descriptors. The child must still be able to
# print ordinary output without writing to either message channel.
sub capture_launch {
    my ($start) = @_;
    my ($log) = tempfile(UNLINK => 1);
    open my $out, '>&', \*STDOUT or die $!;
    open my $err, '>&', \*STDERR or die $!;
    POSIX::dup2(fileno($log), $_) or die $! for 1, 2;
    my $worker = eval { $start->() };
    my $error = $@;
    POSIX::dup2(fileno($out), 1) or die $!;
    POSIX::dup2(fileno($err), 2) or die $!;
    die $error unless $worker;
    return ($worker, $log);
}

sub channels {
    return (channels_in => [Future::IO::Channel->new(@_)],
            channels_out => [Future::IO::Channel->new(@_)]);
}

sub failed_worker {
    my ($worker, $expect) = @_;
    my @failure = $worker->result_future->await->failure;
    is $failure[1], 'routine', 'worker failure';
    like $failure[4], $expect, 'private diagnostic' if $expect;
    for my $out (@{$worker->_session->{channels_out}}) {
        is (($out->recv->await->failure)[1], 'eof', 'no application data');
    }
    is [$worker->stop->await->failure], \@failure, 'stop preserves failure';
    is waitpid($failure[2], POSIX::WNOHANG()), -1, 'already collected';
}

for my $model (qw(fork spawn)) {
    subtest "$model named channels" => sub {
        no warnings 'once';
        local $RoutineFixture::parent_state = 42;
        for my $codec (qw(Storable Sereal)) {
            next if $codec eq 'Sereal' && !$sereal;
            my %channels = channels(codec => $codec, max_frame_size => 512);
            my ($worker, $log) = capture_launch(sub {
                local @INC = (sub { return }, @INC);
                Future::IO::Routine->new(%channels, model => $model, module => $module, func => 'echo');
            });
            is [$channels{channels_in}[0]->send(['value'])->get], [], 'sent request';
            is scalar $channels{channels_out}[0]->recv->get, ['VALUE', $model eq 'fork' ? 42 : undef, $codec,
                [1, 1], [1, 1]], "$codec, interpreter state, blocking channels protected from exec";
            is [$worker->stop->get], [], 'clean exit';
            seek($log, 0, 0) or die $!;
            is [<$log>], ["worker stdout\n", "worker stderr\n"], 'independent stdout and stderr';
            ok !exists $INC{'RoutineFixture.pm'}, 'no parent require';
        }
    };

    subtest "$model reports child load, lookup and execution errors" => sub {
        for my $case (
            ['RoutineFixtureMissing', 'echo', qr/RoutineFixtureMissing\.pm/],
            [$module, 'absent', qr/absent/],
            [$module, 'fail', qr/entry threw/],
        ) {
            my ($name, $func, $expect) = @$case;
            my $r = Future::IO::Routine->new(
                model => $model, module => $name, func => $func, channels(max_frame_size => 1),
            );
            failed_worker($r, $expect);
        }
    };
}

subtest 'ordered setup runs before loading a named module' => sub {
    local $ENV{FIO_PARENT} = 1;
    local @INC = (abs_path('t/lib'), @INC);
    my $cwd = getcwd();
    mkdir "$dir/child" or die $!;
    my %channels = channels();
    my $r = Future::IO::Routine->new(
        %channels, module => $module, func => 'settings',
        setup => [chdir => $dir, env => { FIO_EARLY => 1 },
                  chdir => 'child', env => { FIO_FINAL => 'yes' }],
    );
    is scalar $channels{channels_out}[0]->recv->get, [abs_path("$dir/child"), undef, undef, 'yes'], 'relative chdir and full replacement';
    is [$r->stop->get], [], 'collected';
    is $ENV{FIO_PARENT}, 1, 'parent environment unchanged';
    is getcwd(), $cwd, 'parent directory unchanged';
};

subtest 'setup applies to callbacks and a failed step stops execution' => sub {
    my %channels = channels();
    my $r = Future::IO::Routine->new(
        %channels, code => sub { $_[1]->send([$ENV{FIO_MARKER}]); return 0 }, setup => [env => { FIO_MARKER => 'ok' }],
    );
    is scalar $channels{channels_out}[0]->recv->get, ['ok'], 'callback saw new environment';
    is [$r->stop->get], [], 'collected';
    failed_worker(Future::IO::Routine->new(
        channels(), code => sub { $_[1]->send(['unexpected']) }, setup => [chdir => "$dir/missing", chdir => $dir],
    ), qr/chdir.*missing/);
};

subtest 'spawn keeps ordered directory names and the fresh interpreter guard' => sub {
    my $first = "$dir/first 'library'";
    mkdir $first or die $!;
    local @INC = (sub { return }, $first, sub { return }, $dir, @INC);
    local $ENV{PERL5LIB} = abs_path('t/lib');
    local $ENV{PERL5OPT} = '-MNoIOAsync';
    my %channels = channels();
    my $r = Future::IO::Routine->new(%channels, model => 'spawn', module => $module, func => 'paths');
    is scalar $channels{channels_out}[0]->recv->get, [$first, $dir, 1, []], 'no parent hooks or leftover bootstrap arguments';
    is [$r->stop->get], [], 'collected';
};

subtest 'spawn never falls back to fork' => sub {
    my $start = sub { Future::IO::Routine->new(channels(codec => 'Storable'), model => 'spawn', module => $module, func => 'fail') };
    {
        local $^X = "$dir/no-such-perl";
        failed_worker($start->(), qr/exec.*no-such-perl/);
    }
    {
        local @INC;
        my ($r, $log) = capture_launch($start);
        # The interpreter exits before the Routine bootstrap can report
        # an exception. As with IO::Async::Routine this is a process exit.
        isnt scalar $r->result_future->get, 0, 'fresh interpreter failed before loading Routine';
        is [$r->stop->get], [], 'interpreter collected';
        is waitpid(substr($r->id, 1), POSIX::WNOHANG()), -1, 'already collected';
        seek($log, 0, 0) or die $!;
        like join('', <$log>), qr/Future\/IO\/Routine/, 'missing bootstrap';
    }
};

subtest 'spawn requires the exact codec in the new interpreter' => sub {
    plan skip_all => 'Sereal unavailable' unless $sereal;
    mkdir "$dir/Sereal" or die $!;
    open my $fh, '>', "$dir/Sereal/Decoder.pm" or die $!;
    print $fh 'die "decoder unavailable\n";';
    close $fh or die $!;
    local @INC = ($dir, @INC);
    failed_worker(Future::IO::Routine->new(channels(codec => 'Sereal'), model => 'spawn', module => $module, func => 'fail'),
        qr/decoder unavailable/);
};

alarm 0;
done_testing;
