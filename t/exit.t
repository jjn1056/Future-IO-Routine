use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use POSIX ();
use Scalar::Util qw(weaken);
use Future::IO::Routine;
use Future::IO::Channel;

local $SIG{ALRM} = sub { die "exit test timed out\n" };
alarm 20;

subtest 'terminal status bounds one loop wait without timing out the PID' => sub {
    my (@delays, $timer);
    no warnings 'redefine';
    local *Future::IO::sleep = sub {
        push @delays, $_[1];
        my $wake = Future->new;
        $timer = $wake;
        weaken $timer;
        return $wake;
    };

    my ($status, $wait) = (Future->new, Future->new);
    my $exit = Future::IO::Routine::_exit_result(42, $status, $wait);
    is \@delays, [], 'no wake while status is pending';
    $status->done(undef);
    is \@delays, [0.005], 'one short wake at EOF';
    ok $timer && !$timer->is_ready, 'the wake is kept alive';
    $timer->done if $timer;
    ok !$wait->is_ready && !$exit->is_ready, 'the original wait is still pending';
    is \@delays, [0.005], 'the wake does not repeat';
    $wait->done(0);
    is [$exit->get], [0], 'late collection succeeds';
    ok !defined $timer, 'wake released';
};

subtest 'collection cancels an outstanding wake before publishing exit' => sub {
    my $timer = Future->new;
    no warnings 'redefine';
    local *Future::IO::sleep = sub { $timer };
    my $wait = Future->new;
    my $exit = Future::IO::Routine::_exit_result(42, Future->done("error\n"), $wait);
    my $cancelled;
    $exit->on_ready(sub { $cancelled = $timer->is_cancelled });
    $wait->done(256);
    ok $cancelled, 'outstanding wake cancelled';
    is [($exit->failure)[1..4]], ['routine', 42, 256, "error\n"], 'diagnostic preserved';
};

subtest 'collection before private status needs no wake' => sub {
    my @delays;
    no warnings 'redefine';
    local *Future::IO::sleep = sub { push @delays, $_[1]; Future->new };
    for my $initial (0, 1) {
        my $status = Future->new;
        my $wait = $initial ? Future->done(0) : Future->new;
        my $exit = Future::IO::Routine::_exit_result(42, $status, $wait);
        $wait->done(0) unless $initial;
        ok !$exit->is_ready, 'status still required';
        $status->done(undef);
        is [$exit->get], [0], 'both operations complete';
    }
    is \@delays, [], 'no timer after collection';
};

subtest 'wake registration errors leave collection authoritative' => sub {
    for my $throws (0, 1) {
        my @delays;
        no warnings 'redefine';
        local *Future::IO::sleep = sub {
            push @delays, $_[1];
            die "timer unavailable\n" if $throws;
            return Future->fail("timer unavailable\n");
        };
        my ($status, $wait) = (Future->new, Future->new);
        my $exit = Future::IO::Routine::_exit_result(42, $status, $wait);
        $status->done("error\n");
        is \@delays, [0.005], 'one attempt';
        ok !$wait->is_ready && !$exit->is_ready, 'no early failure';
        $wait->fail("lost status\n");
        is [$exit->failure], ["Cannot reap worker 42: lost status\n", 'reap', 42, undef, "error\n"],
            'original wait error and diagnostic';
    }
};

subtest 'a failed exit leaves the last reply for its reader' => sub {
    my @registered;
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        push @registered, $_[1];
        return $real->(@_);
    };

    my $out = Future::IO::Channel->new;
    my $bad = Future::IO::Routine->new(channels_out => [$out], code => sub {
        $out->send(['last']);
        die "after reply\n";
    });
    my $pid = $bad->_session->{pid};
    my $first = $bad->result_future;
    $first->cancel;
    is (($bad->result_future->await->failure)[1], 'routine', 'abnormal exit');
    my @failure = $bad->result_future->failure;
    like $failure[0], qr/after reply/, 'message includes child error';
    is [@failure[1..4]], ['routine', $pid, 1 << 8, "after reply\n"], 'full details';
    is scalar $out->recv->get, ['last'], 'output survived process exit';
    is (($out->recv->await->failure)[1], 'eof', 'last message followed by EOF');
    is [$bad->result_future->failure], \@failure, 'same outcome after EOF';
    is \@registered, [$pid], 'one wait registration';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already collected';
};

subtest 'exit code and signal preserve raw wait status' => sub {
    my $returned = Future::IO::Routine->new(code => sub { POSIX::_exit(9) });
    is scalar $returned->result_future->get, 9, 'nonzero exit code';
    is scalar $returned->_session->{wait}->get, 9 << 8, 'raw wait status';
    for my $case (
        [sub { kill 'KILL', $$ }, POSIX::SIGKILL(), qr/signal.*9/i],
    ) {
        my ($code, $status, $message) = @$case;
        my $r = Future::IO::Routine->new(code => $code);
        my @failure = $r->result_future->await->failure;
        like $failure[0], $message, 'cause of death';
        is [@failure[1..4]], ['worker', $r->_session->{pid}, $status, undef], 'raw status';
    }
};

subtest 'child setup errors follow the private path' => sub {
    no warnings 'redefine';
    local *Future::IO::Routine::_Fork::_isolate = sub { die "setup failed\n" };
    my $out = Future::IO::Channel->new;
    my $r = Future::IO::Routine->new(channels_out => [$out], code => sub { $out->send(['unexpected']) });
    my @failure = $r->result_future->await->failure;
    is [@failure[1..4]], ['routine', $r->_session->{pid}, 1 << 8, "setup failed\n"], 'setup';
    is (($out->recv->await->failure)[1], 'eof', 'no callback or diagnostic on user channel');
};

subtest 'a partial final record fails recv independently of exit' => sub {
    my $out = Future::IO::Channel->new;
    my $r = Future::IO::Routine->new(channels_out => [$out], code => sub {
        $out->send(['whole']);
        syswrite($out->{fh}, "\x00\x00") == 2 or die "write: $!";
        return 0;
    });
    is [$r->result_future->get], [0], 'normal exit before reading';
    is scalar $out->recv->get, ['whole'], 'first record complete';
    is (($out->recv->await->failure)[1], 'protocol', 'partial final header');
    is [$r->result_future->get], [0], 'stream error did not alter exit';
};

subtest 'lost wait status still includes the diagnostic' => sub {
    my @registered;
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        push @registered, $_[1];
        return $real->(@_)->then(sub { Future->fail("missing status\n") });
    };
    my $lost = Future::IO::Routine->new(code => sub { die "worker failure\n" });
    my $pid = $lost->_session->{pid};
    is (($lost->result_future->await->failure)[1], 'reap', 'wait failure visible');
    my @failure = $lost->result_future->failure;
    like $failure[0], qr/missing status/, 'backend error visible';
    is [@failure[1..4]], ['reap', $pid, undef, "worker failure\n"], 'status unavailable';
    is \@registered, [$pid], 'no second registration';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'real wait ran before injection';
};

subtest 'a broken private channel still waits for collection' => sub {
    my $real = \&Future::IO::poll;
    my $first = 1;
    no warnings 'redefine';
    local *Future::IO::poll = sub {
        my $poll = $real->(@_);
        return $poll unless $first;
        $first = 0;
        return $poll->then(sub { Future->fail("lost diagnostic\n") });
    };
    my $r = Future::IO::Routine->new(code => sub {});
    my $pid = $r->_session->{pid};
    my @failure = $r->result_future->await->failure;
    like $failure[0], qr/lost diagnostic/, 'status transport failure visible';
    is [@failure[1..4]], ['reap', $pid, 0, undef], 'preserved wait status';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already collected';
};

alarm 0;
done_testing;
