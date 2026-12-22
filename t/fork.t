use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Errno qw(EINTR);
use POSIX ();
use Scalar::Util qw(weaken);
use Future::IO::Routine;
use Future::IO::Channel;

local $SIG{ALRM} = sub { die "fork test timed out\n" };
alarm 20;

subtest 'validate before launch' => sub {
    my $started = 0;
    no warnings 'redefine';
    local *Future::IO::Routine::_Fork::launch = sub { ++$started; die "unexpected launch\n" };
    my $new = sub { Future::IO::Routine->new(code => sub {}, @_) };
    like dies { Future::IO::Routine->new }, qr/code/, 'missing callback';
    like dies { Future::IO::Routine->new(code => 1) }, qr/code/, 'bad callback';
    like dies { $new->('bad') }, qr/pairs/, 'odd number of options';
    like dies { $new->(other => 1) }, qr/other/, 'unknown option';
    like dies { $new->(codec => 'JSON') }, qr/codec/, 'unknown codec';
    like dies { $new->(max_frame_size => 0) }, qr/max_frame_size/, 'bad limit';
    like dies { $new->(keep_fds => undef) }, qr/keep_fds/, 'handle list required';
    like dies { $new->(keep_fds => [1]) }, qr/keep_fds/, 'raw descriptor rejected';
    open my $memory, '<', \"text" or die "open: $!";
    like dies { $new->(keep_fds => [$memory]) }, qr/keep_fds/, 'requires a real descriptor';
    local $Future::IO::IMPL = 'Future::IO::_DefaultImpl';
    like dies { $new->() }, qr/waitpid/, 'backend missing a required operation';
    is $started, 0, 'no child attempted';
};

subtest 'no user code on failed ownership' => sub {
    for my $mode (qw(throw fail cancel invalid)) {
        pipe(my $rd, my $wr) or die "pipe: $!";
        my ($pid, $count);
        no warnings 'redefine';
        local *Future::IO::waitpid = sub {
            $pid = $_[1];
            ++$count;
            die "refused\n" if $mode eq 'throw';
            return Future->fail("refused\n") if $mode eq 'fail';
            return 'invalid' if $mode eq 'invalid';
            return Future->new->cancel;
        };
        my $launch = sub {
            Future::IO::Routine->new(
                keep_fds => [$wr],
                code => sub { syswrite $wr, 'x' },
            );
        };
        like dies { $launch->() }, qr/waitpid/, 'failed registration throws';
        is $count, 1, "$mode attempted once";
        close $wr or die "close: $!";
        defined sysread($rd, my $marker, 1) or die "read: $!";
        is $marker, '', 'no application code before ownership';
        is waitpid($pid, POSIX::WNOHANG()), -1, 'failed launch reaped';
    }
};

for my $mode (qw(throw fail cancel)) {
    subtest "status registration is part of the start gate ($mode)" => sub {
        pipe(my $rd, my $wr) or die "pipe: $!";
        my ($pid, $wait, $waits, $polls);
        my $real = \&Future::IO::waitpid;
        my $poll = \&Future::IO::poll;
        no warnings 'redefine';
        local *Future::IO::waitpid = sub {
            $pid = $_[1];
            ++$waits;
            return $wait = $real->(@_);
        };
        local *Future::IO::poll = sub {
            return $poll->(@_) if $polls++;
            die "status refused\n" if $mode eq 'throw';
            return Future->fail("status refused\n") if $mode eq 'fail';
            return Future->new->cancel;
        };
        my $error = dies {
            Future::IO::Routine->new(keep_fds => [$wr], code => sub { syswrite $wr, 'x' });
        };
        like "$error", $mode eq 'cancel' ? qr/status.*cancel/i : qr/status refused/,
            'status failure reported at launch';
        is ref($error), 'Future::IO::Routine::LaunchError', 'registered failure has a cleanup observer';
        my @weak;
        for (1..20) {
            my $observer = $error->cleanup_future;
            push @weak, $observer;
            weaken $weak[-1];
            $observer->cancel;
        }
        is scalar(grep { defined } @weak), 0, 'cancelled observers released immediately';
        ok !$wait->is_ready, 'cancellation leaves the backend wait pending';
        is [$error->cleanup_future->get], [], 'independent waiter drives cleanup';
        ok $wait->is_done, 'original wait completed';
        for (1..20) {
            my $observer = $error->cleanup_future;
            push @weak, $observer;
            weaken $weak[-1];
        }
        is scalar(grep { defined } @weak), 0, 'completed observers released';
        is $waits, 1, 'one backend wait';
        close $wr or die "close: $!";
        is sysread($rd, my $marker, 1), 0, 'no user code without status path';
        is waitpid($pid, POSIX::WNOHANG()), -1, 'backend reaped gated child';
    };
}

subtest 'Routine reports a missing wait status after an aborted start' => sub {
    my ($pid, $count);
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        $pid = $_[1];
        ++$count;
        return $real->(@_)->then(sub { Future->done(undef) });
    };
    local *Future::IO::Routine::_Fork::_start_child = sub { die "gate failed\n" };
    my $error = dies { Future::IO::Routine->new(code => sub {}) };
    is "$error", "gate failed\n", 'preserved launch diagnostic';
    my $observer = $error->cleanup_future;
    undef $error;
    my @failure = $observer->await->failure;
    is [@failure[1..4]], ['reap', $pid, undef, undef], 'failed cleanup carries the PID';
    like $failure[0], qr/no wait status/, 'separate collection error';
    is $count, 1, 'no second registration';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'backend collected the child';
};

subtest 'spawn has the same launch gate and sole PID owner' => sub {
    my ($pid, $count);
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        $pid = $_[1];
        ++$count;
        return $real->(@_);
    };
    local *Future::IO::Routine::_Fork::_start_child = sub { die "spawn gate failed\n" };
    my $error = dies {
        Future::IO::Routine->new(model => 'spawn', module => 'RoutineFixture', func => 'fail',
            channels_in => [Future::IO::Channel->new], channels_out => [Future::IO::Channel->new]);
    };
    is ref($error), 'Future::IO::Routine::LaunchError', 'gate failure after registration';
    is "$error", "spawn gate failed\n", 'preserved launch diagnostic';
    is [$error->cleanup_future->get], [], 'backend collected the worker';
    is $count, 1, 'one registration';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'no zombie';
};

subtest 'child exits before registration' => sub {
    pipe(my $rd, my $wr) or die "pipe: $!";
    my ($pid, $wait, $count);
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::Routine::_Fork::_child = sub { POSIX::_exit(7) };
    local *Future::IO::waitpid = sub {
        $pid = $_[1];
        ++$count;
        close $wr or die "close: $!";
        # The child exits before closing its inherited copy of the writer.
        my $n;
        do { $n = sysread($rd, my $byte, 1) } while !defined($n) && $! == EINTR;
        die "expected marker EOF: $!" unless defined $n && $n == 0;
        return $wait = $real->(@_);
    };
    like dies { Future::IO::Routine->new(code => sub {}) }, qr/start/i, 'gate fails';
    is $count, 1, 'registered once';
    is $wait->get, 7 << 8, 'single backend wait owns exit status';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already collected';
};

subtest 'one exchange and a silent return' => sub {
    my @registered;
    my $real = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        push @registered, $_[1];
        return $real->(@_);
    };
    my ($input, $output) = map { Future::IO::Channel->new(codec => 'Storable', max_frame_size => 512) } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            $out->send([$in->recv->[0], $$, !!$in->{fh}->blocking, !!$out->{fh}->blocking]);
            return 0;
        },
    );
    my $s = $r->_session;
    ok !$input->{fh}->blocking && !$output->{fh}->blocking, 'parent is nonblocking';
    is [$input->send([0])->get], [], 'sent one message';
    is scalar $output->recv->get, [0, $s->{pid}, 1, 1], 'child uses blocking channels';
    is (($output->recv->await->failure)[1], 'eof', 'clean EOF');
    my $silent = Future::IO::Routine->new(code => sub { return 9 });
    is [$silent->result_future->get], [9], 'routine returns the exit code';
    is \@registered, [$s->{pid}, $silent->_session->{pid}], 'one registration per child';
    for my $worker ($r, $silent) {
        my $session = $worker->_session;
        is $session->{wait}->get, $worker == $silent ? 9 << 8 : 0, 'normal exit';
        is [$session->{status}->get], [undef], 'no diagnostic';
        is waitpid($session->{pid}, POSIX::WNOHANG()), -1, 'no zombie';
    }
};

{
    package Local::BadDiagnostic;
    use overload '""' => sub { die "format failed\n" }, fallback => 1;
}

subtest 'private diagnostics are bounded and independent of reads' => sub {
    for my $error ("prefix\n" . ('x' x 200_000), bless({}, 'Local::BadDiagnostic')) {
        my $output = Future::IO::Channel->new(max_frame_size => 1);
        my $r = Future::IO::Routine->new(
            channels_out => [$output],
            code => sub { die $error },
        );
        my $s = $r->_session;
        my $diagnostic = $s->{status}->get;
        like $diagnostic, ref($error) ? qr/worker failed/i : qr/^prefix/, 'diagnostic';
        ok length($diagnostic) <= 4096, 'bounded';
        isnt $s->{wait}->get, 0, 'exception exits unsuccessfully';
        is (($output->recv->await->failure)[1], 'eof', 'diagnostic never reaches user stream');
    }
};

alarm 0;
done_testing;
