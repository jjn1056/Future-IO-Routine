use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Errno qw(EINTR);
use POSIX ();
use Scalar::Util qw(weaken);
use Future::IO::Channel;
use Future::IO::Routine;

local $SIG{ALRM} = sub { die "stop test timed out\n" };
alarm 30;

sub await_gate {
    my ($gate) = @_;
    my $n;
    do { $n = sysread($gate, my $byte, 1) } while !defined($n) && $! == EINTR;
    die "missing gate\n" unless $n;
}

subtest 'drain while flushing, even after cancellation and owner loss' => sub {
    my ($active, $registrations) = (0, 0);
    my $track = sub {
        my ($watch) = @_;
        ++$active;
        return $watch->on_ready(sub { --$active });
    };
    my ($poll, $sleep, $waitpid) = (\&Future::IO::poll, \&Future::IO::sleep, \&Future::IO::waitpid);
    no warnings 'redefine';
    local *Future::IO::poll = sub { $track->($poll->(@_)) };
    local *Future::IO::sleep = sub { $track->($sleep->(@_)) };
    local *Future::IO::waitpid = sub { ++$registrations; $track->($waitpid->(@_)) };

    pipe(my $gate, my $release) or die "pipe: $!";
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        keep_fds => [$gate],
        code => sub {
            my ($in, $out) = @_;
            await_gate($gate);
            $out->send(['a' x 2_097_152]);
            $out->send(['b' x 2_097_152]);
            die "wrong request\n" unless $in->recv->[0] eq 'x' x 2_097_152;
            die "extra request\n" if defined $in->recv;
        },
    );
    close $gate or die "close: $!";
    my $pid = $r->_session->{pid};
    my @weak = ($r, $r->_session, $input, $output);
    weaken $_ for @weak;
    my $first = $output->recv;
    my $send = $input->send(['x' x 2_097_152]);
    my $stop = $r->stop;
    my $again = $r->stop;
    $stop->cancel;
    ok $stop->is_cancelled && !$again->is_ready, 'independent stop observers';
    is (($output->recv->failure)[1], 'stopped', 'no new reads');
    is (($input->send([0])->failure)[1], 'stopped', 'no new writes');
    undef $input;
    undef $output;
    undef $r;
    ok !defined $weak[0], 'owner released while shutdown pending';
    Future::IO->sleep(0.01)->get;
    ok !$send->is_ready && !$again->is_ready, 'timer fired under pressure';
    syswrite($release, 'x') or die "release: $!";
    is length($first->get->[0]), 2_097_152, 'existing waiter satisfied';
    is substr($first->get->[0], 0, 1), 'a', 'first record went to waiter';
    is [$send->get, $again->get], [], 'both directions drained';
    is $active, 0, 'all watches released';
    is $registrations, 1, 'one PID wait';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already reaped';
    is scalar(grep { defined } @weak), 0, 'cleanup state released';
};

subtest 'a cancelled receiver gives way to the drain' => sub {
    pipe(my $gate, my $release) or die "pipe: $!";
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        keep_fds => [$gate],
        code => sub {
            await_gate($gate);
            $_[1]->send(['x' x 2_097_152]);
            return 0;
        },
    );
    close $gate or die "close: $!";
    my $reader = $output->recv;
    my $stop = $r->stop;
    $reader->cancel;
    my @weak;
    for (1..100) {
        my $observer = $r->stop;
        push @weak, $observer;
        weaken $weak[-1];
        $observer->cancel;
    }
    is scalar(grep { defined } @weak), 0, 'cancelled stop observers released';
    syswrite($release, 'x') or die "release: $!";
    is [$stop->get, $r->stop->get, $input->close->get], [], 'repeat after drain';
    ok $reader->is_cancelled, 'no delivery to cancelled waiter';
    is (($output->recv->failure)[1], 'stopped', 'no reads after stop');
};

subtest 'no reader and many small messages' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            die "extra input\n" if defined $in->recv;
            $out->send([$_ % 2 ? '' : 0]) for 1..4096;
            return 0;
        },
    );
    my @warnings;
    local $SIG{__WARN__} = sub { push @warnings, @_ };
    is [$r->stop->get], [], 'all false values discarded through EOF';
    is \@warnings, [], 'no deep recursion';
};

subtest 'stop alone reports worker death' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            $_[1]->send(['unread']);
            die "failure after reply\n";
        },
    );
    my $pid = $r->_session->{pid};
    my @failure = $r->stop->await->failure;
    is [@failure[1..4]], ['routine', $pid, 1 << 8, "failure after reply\n"], 'worker details';
    is [$r->stop->failure], \@failure, 'stable stop failure';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already reaped';
};

subtest 'a clean exit cannot hide malformed output' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            $out->send(['first']);
            syswrite($out->{fh}, "\x01") or die "write: $!";
            return 0;
        },
    );
    is [$r->result_future->get], [0], 'child already reaped';
    is (($r->stop->await->failure)[1], 'protocol', 'drain checked trailing bytes');
};

subtest 'the first transport error survives both streams failing before stop' => sub {
    for my $first (qw(protocol io)) {
        my ($input, $output) = map { Future::IO::Channel->new } 1..2;
        my $r = Future::IO::Routine->new(
            channels_in => [$input], channels_out => [$output],
            code => sub {
                syswrite($_[1]{fh}, "\x01") or die "write: $!";
            },
        );
        $r->result_future->get;
        my %operation = (
            protocol => sub { $output->recv },
            io       => sub { $input->send(['x' x 2_097_152]) },
        );
        my $second = $first eq 'protocol' ? 'io' : 'protocol';
        is (($operation{$first}->()->await->failure)[1], $first, 'first failure');
        is (($operation{$second}->()->await->failure)[1], $second, 'second failure');
        is (($r->stop->await->failure)[1], $first, 'first error retained');
        is (($input->send([0])->failure)[1], 'stopped', 'no writes after failed stop');
    }
};

subtest 'completed shutdown releases private Futures and repeated observers' => sub {
    my @weak;
    {
        my $r = Future::IO::Routine->new(code => sub {});
        $r->stop->get;
        for my $name (qw(stop result_future)) {
            for (1..10) {
                my $observer = $r->$name();
                push @weak, $observer;
                weaken $weak[-1];
            }
        }
        is scalar(grep { defined } @weak), 0, 'settled observers released';
        @weak = @{$r->_session}{qw(stop result wait status)};
        weaken $_ for @weak;
    }
    is scalar(grep { defined } @weak), 0, 'private Futures released';
};

subtest 'a failed read still waits for exit and includes child diagnostics' => sub {
    pipe(my $gate, my $release) or die "pipe: $!";
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        keep_fds => [$gate],
        code => sub {
            my ($in, $out) = @_;
            die "extra input\n" if defined $in->recv;
            syswrite($out->{fh}, pack('N', 0)) == 4 or die "write: $!";
            await_gate($gate);
            die "later exception\n";
        },
    );
    close $gate or die "close: $!";
    my $read = $output->recv;
    my $stop = $r->stop;
    is (($read->await->failure)[1], 'protocol', 'pending waiter sees malformed input');
    ok !$stop->is_ready, 'stop waits for exit after transport failure';
    syswrite($release, 'x') or die "release: $!";
    my @failure = $stop->await->failure;
    is [@failure[1..4]], ['protocol', $r->_session->{pid}, 1 << 8, "later exception\n"],
        'protocol error with process details';
    like $failure[0], qr/header/i, 'retained transport cause';
    like $failure[0], qr/later exception/, 'included child error';
    is (($r->result_future->failure)[1], 'routine', 'exit remains independent');
};

subtest 'lost status remains visible with clean or malformed output' => sub {
    my $waitpid = \&Future::IO::waitpid;
    no warnings 'redefine';
    local *Future::IO::waitpid = sub {
        return $waitpid->(@_)->then(sub { Future->fail("missing status\n") });
    };
    for my $malformed (0, 1) {
        my ($input, $output) = map { Future::IO::Channel->new } 1..2;
        my $r = Future::IO::Routine->new(
            channels_in => [$input], channels_out => [$output],
            code => sub {
                return unless $malformed;
                syswrite($_[1]{fh}, "\x01") or die "write: $!";
            },
        );
        my @failure = $r->stop->await->failure;
        is $failure[1], $malformed ? 'protocol' : 'reap', 'first transport error or lost wait';
        like $failure[0], qr/missing status/, 'lost status visible on shutdown';
        is (($r->result_future->failure)[1], 'reap', 'independent exit failure');
    }
};

subtest 'owner loss starts shutdown without a stop observer' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output],
        code => sub {
            my ($in, $out) = @_;
            die "extra input\n" if defined $in->recv;
            $out->send(['x' x 2_097_152]);
            return 0;
        },
    );
    my $pid = $r->_session->{pid};
    my $exit = $r->result_future;
    my $weak = $r;
    weaken $weak;
    undef $input;
    undef $output;
    undef $r;
    ok !defined $weak, 'owner released';
    is [$exit->get], [0], 'input closed and output drained';
    is waitpid($pid, POSIX::WNOHANG()), -1, 'already collected';
};

subtest 'an inherited owner cannot start cleanup' => sub {
    my ($input, $output) = map { Future::IO::Channel->new } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$input], channels_out => [$output], code => sub { $_[0]->recv });
    my $second = Future::IO::Routine->new(code => sub {
        my $session = $r->{session};
        eval { $r->stop };
        die "inherited stop accepted\n" unless $@ =~ /process/;
        undef $r;
        die "inherited destructor started cleanup\n" if $session->{stop};
    });
    is [$second->stop->get], [], 'copied object left alone';
    is [$r->stop->get], [], 'original owner shut down normally';
};

alarm 0;
done_testing;
