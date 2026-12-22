use strict;
use warnings;
use Test2::V0;
use Future;
use Future::IO;
use Scalar::Util qw(weaken);
use Socket qw(AF_UNIX SOCK_STREAM);
use Future::IO::Channel;
use Storable ();
use Future::IO::Routine::_Backend;

# Keep the raw poll alive until dispatch unwinds, as real drivers do.
{
    package Local::Loop;
    sub waitpid { die 'unexpected process watch' }
    sub sleep {
        my ($self, $delay) = @_;
        if (my $mode = $self->{timer_mode}) {
            push @{$self->{delays}}, $delay;
            if (!$delay || $self->{all_timers}) {
                die "timer refused\n" if $mode eq 'throw';
                return Future->fail('timer failed') if $mode eq 'fail';
                return Future->done if $mode eq 'done';
            }
        }
        push @{$self->{timers}}, my $timer = Future->new;
        return $timer;
    }
    sub poll {
        my ($self, $fh, $events) = @_;
        die "poll refused\n" if $self->{refuse};
        die 'expected a read' unless $events == Future::IO::POLLIN();
        push @{$self->{reads}}, my $watch = Future->new;
        return $watch;
    }
    sub ready {
        my ($self, $error) = @_;
        my $watch = $self->{reads}[0] or die 'no pending poll';
        $error ? $watch->fail($error) : $watch->done(Future::IO::POLLIN());
        $self->{before_remove}->() if $self->{before_remove};
        shift @{$self->{reads}};
    }
    sub tick {
        my ($self) = @_;
        my $timers = delete $self->{timers};
        $_->done for grep { !$_->is_cancelled } @$timers;
    }
}

my $loop = bless {}, 'Local::Loop';
local $Future::IO::IMPL = $loop;
my $backend = Future::IO::Routine::_Backend->new;
sub channel {
    my ($fh, $direction) = @_;
    my $ch = Future::IO::Channel->new(codec => 'Storable', max_frame_size => 1024);
    $ch->setup_async_mode(backend => $backend, $direction . '_handle' => $fh);
    return $ch;
}

sub frame {
    my $bytes = Storable::freeze([$_[0]]);
    return pack('I', length $bytes) . $bytes;
}

sub reader {
    socketpair(my $fh, my $peer, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    return (channel($fh, 'read'), $peer, $fh);
}
sub put_bytes {
    my ($peer, $bytes) = @_;
    syswrite($peer, $bytes) == length($bytes) or die "write: $!";
}

local $SIG{ALRM} = sub { die "channel test timed out\n" };
alarm 15;

subtest 'a cancelled receive keeps its position without retaining its Future' => sub {
    my ($in, $peer, $fh) = reader();
    my $bytes = frame('withdrawn');
    put_bytes($peer, substr($bytes, 0, 2));
    my $first = $in->recv;
    my $second = $in->recv;
    my $third = $in->recv;
    is scalar @{$loop->{reads}}, 1, 'one shared read watch';
    put_bytes($peer, substr($bytes, 2, 4));
    $loop->ready;
    $loop->tick;
    ok !$first->is_ready, 'partial payload';
    $first->cancel;
    weaken $first;
    ok !defined $first, 'released cancelled Future';
    put_bytes($peer, substr($bytes, 6) . frame(0) . frame(''));
    $loop->ready;
    $loop->tick;
    is [$second->get, $third->get], [[0], ['']], 'later records in order';

    my $eof = $in->recv;
    close $peer or die "close: $!";
    $loop->ready;
    ok defined fileno($fh), 'descriptor survives readiness dispatch';
    $loop->tick;
    is [($eof->failure)[1], ($in->recv->failure)[1]], [qw(eof eof)], 'stable clean EOF';
    ok !defined fileno($fh), 'closed after dispatch';
    is scalar @{$loop->{reads}}, 0, 'no live watches at close';
};

subtest 'an inline timer cannot close a watched descriptor' => sub {
    for my $mode (qw(throw fail done)) {
        my ($in, $peer, $fh) = reader();
        local $loop->{timer_mode} = $mode;
        local $loop->{delays} = [];
        my $read = $in->recv;
        close $peer or die "close: $!";
        $loop->ready;
        ok defined fileno($fh), "$mode left the descriptor open through dispatch";
        ok !$read->is_ready, "$mode deferred completion";
        is $loop->{delays}, [0, 0.001], 'bounded fallback';
        $loop->tick;
        if ($mode eq 'done') {
            is (($read->failure)[1], 'eof', 'inline success deferred EOF');
        }
        else {
            is (($read->failure)[1], 'io', 'scheduler failure propagated');
        }
        ok !defined fileno($fh), 'closed on the later turn';
    }
};

subtest 'no asynchronous timer available' => sub {
    for my $mode (qw(throw fail done)) {
        my ($in, $peer, $fh) = reader();
        local $loop->{timer_mode} = $mode;
        local $loop->{all_timers} = 1;
        local $loop->{delays} = [];
        my $read = $in->recv;
        close $peer or die "close: $!";
        weaken $fh;
        local $loop->{before_remove} = sub {
            ok defined($fh) && defined(fileno $fh), "$mode kept descriptor alive through dispatch";
        };
        $loop->ready;
        ok !defined $fh, 'descriptor released with the poll while endpoint still held';
        is $loop->{delays}, [0, 0.001], 'no unbounded retry';
        is (($read->failure)[1], 'io', 'scheduler failure propagated');
        is [$in->recv->failure], [$read->failure], 'endpoint remains unusable';
    }
};

subtest 'a poll cancelled during dispatch still defers closing' => sub {
    my ($in, $peer, $fh) = reader();
    my $read = $in->recv;
    my $watch = shift @{$loop->{reads}};
    $watch->cancel;
    ok !$read->is_ready && defined fileno($fh), 'no inline close';
    $loop->tick;
    is (($read->failure)[1], 'io', 'cancel propagated on the later turn');
    ok !defined fileno($fh), 'closed after dispatch';
};

subtest 'a failure callback drops the last owner during poll dispatch' => sub {
    for my $mode (qw(throw fail done)) {
        my ($in, $peer, $fh) = reader();
        local $loop->{timer_mode} = $mode;
        local $loop->{all_timers} = 1;
        local $loop->{delays} = [];
        defined $peer->blocking(0) or die "nonblocking: $!";
        weaken $fh;
        my $read = $in->recv->on_fail(sub { undef $in });
        local $loop->{before_remove} = sub {
            ok !defined $in, 'observer dropped the endpoint';
            ok defined($fh) && defined(fileno $fh), "$mode kept descriptor alive through dispatch";
            is sysread($peer, my $byte, 1), 0, 'peer received shutdown';
        };
        $loop->ready;
        is (($read->failure)[1], 'io', 'timer failure reported');
        ok !defined $fh, 'descriptor released with the poll';
    }
};

subtest 'terminal errors preserve the category' => sub {
    for my $case ('poll', 'refused', 'header', 'payload', 'decode') {
        my ($in, $peer, $fh) = reader();
        local $loop->{refuse} = $case eq 'refused';
        my $read = $in->recv;
        unless ($case eq 'refused') {
            put_bytes($peer, "\0") if $case eq 'header';
            put_bytes($peer, substr(frame('short'), 0, -1)) if $case eq 'payload';
            put_bytes($peer, pack('I', 3) . 'bad') if $case eq 'decode';
            close $peer or die "close: $!";
            $loop->ready($case eq 'poll' ? 'poll failed' : undef);
            $loop->tick;
        }
        my $category = $case =~ /poll|refused/ ? 'io' : 'protocol';
        is (($read->failure)[1], $category, $case);
        is [$in->recv->failure], [$read->failure], 'failure is terminal';
        ok !defined fileno($fh), 'failed reader closed';
    }
};

subtest 'a completion callback may start the next receive' => sub {
    my ($in, $peer) = reader();
    my $next;
    my $read = $in->recv->on_done(sub { $next = $in->recv });
    put_bytes($peer, frame(1) . frame(2));
    $loop->ready;
    $loop->tick;
    is [$read->get, $next->get], [[1], [2]], 'slot released before callback';
};

subtest 'cancellation during decode consumes exactly one record' => sub {
    my ($in, $peer) = reader();
    my $read = $in->recv;
    my $decode = $in->{decode};
    local $in->{decode} = sub {
        $read->cancel;
        return $decode->(@_);
    };
    put_bytes($peer, frame(0) . frame(1));
    $loop->ready;
    $loop->tick;
    ok $read->is_cancelled, 'cancelled while decoding';
    is scalar $in->recv->get, [1], 'next receiver takes the next frame';
};

subtest 'the decoder can replace a cancelled reader' => sub {
    my ($in, $peer) = reader();
    my $read = $in->recv;
    my $decode = $in->{decode};
    my $next;
    local $in->{decode} = sub {
        $read->cancel;
        $next //= $in->recv;
        return $decode->(@_);
    };
    put_bytes($peer, frame('one') . frame('two'));
    $loop->ready;
    $loop->tick;
    is scalar $next->get, ['two'], 'replacement consumes the next frame';
};

subtest 'encoding runs with the slot reserved' => sub {
    my ($in, $peer) = reader();
    my $out = channel($peer, 'write');
    my ($encode, $again) = $out->{encode};
    local $out->{encode} = sub {
        local $out->{encode} = $encode;
        $again = dies { $out->send(['nested']) };
        return $encode->(@_);
    };
    is [$out->send(['first'])->get], [], 'accepted first message';
    like $again, qr/recursive send/i, 'nested send rejected';
    is scalar $in->recv->get, ['first'], 'accepted frame went first';
};

subtest 'reject encoding before writing and recover on the same handle' => sub {
    my ($in, $peer) = reader();
    my $out = channel($peer, 'write');
    isa_ok dies { $out->send(undef) }, 'Future::IO::Channel::EncodeError';
    is [$out->send_encoded($out->encode(['ok']))->get], [], 'sent prepared packet';
    is [$out->close->get], [], 'closed writer';
    is (($out->send([1])->failure)[1], 'stopped', 'reject after close');
    is scalar $in->recv->get, ['ok'], 'only valid frame sent';
    is (($in->recv->failure)[1], 'eof', 'end of stream');
};

subtest 'explicit close keeps the handle alive through the driver callback' => sub {
    for my $during (0, 1) {
        my ($in, $peer, $fh) = reader();
        my $pending = $in->recv;
        $in->close unless $during;
        local $loop->{before_remove} = sub {
            $in->close if $during;
            ok defined fileno($fh), 'descriptor still reserved during dispatch';
        };
        $loop->ready;
        is (($pending->failure)[1], 'eof', 'logical close is immediate');
        my $drain = $in->_drain_future;
        $in->_pump;
        ok !$drain->is_ready, 'drain waits for physical close';
        $loop->tick;
        ok $drain->is_done && !defined fileno($fh), 'descriptor released after dispatch';
    }
};

subtest 'exceptions at peer EOF do not strand later receivers or drain' => sub {
    my ($in, $peer) = reader();
    my $end = 0;
    $in->configure(on_eof => sub { ++$end });
    my $first = $in->recv(on_eof => sub { die "broken callback\n" });
    my $next = $in->recv;
    my $drain = $in->_drain_future;
    $in->_pump;
    close $peer;
    $loop->ready;
    like dies { $loop->tick }, qr/broken callback/, 'propagated callback exception';
    is (($first->failure)[1], 'eof', 'first receiver settled');
    ok $next->is_failed && ($next->failure)[1] eq 'eof', 'next receiver settled';
    is $end, 1, 'permanent callback ran';
    ok $drain->is_done, 'drain settled';
};

subtest 'on_eof waits at a partial header until there is a consumer' => sub {
    my ($in, $peer) = reader();
    my @events;
    $in->configure(on_eof => sub { push @events, 'eof' });
    my $data = frame('live');
    put_bytes($peer, substr($data, 0, 2, ''));
    $loop->ready;
    $loop->tick;
    is scalar @{$loop->{reads}}, 0, 'no spinning poll or payload read';
    put_bytes($peer, $data);
    close $peer;
    $in->configure(on_recv => sub { push @events, $_[1] });
    is \@events, [['live'], 'eof'], 'resume from the saved prefix';
};

alarm 0;
done_testing;
