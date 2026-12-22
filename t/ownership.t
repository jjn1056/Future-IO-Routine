use v5.24;
use strict;
use warnings;
use Test2::V0;
use Scalar::Util qw(weaken);
use lib 't/lib';
use Driver;
use Future::IO::Routine;

alarm 20;

# Controlled channels allow the owner to go away before either stream
# completes, without a live descriptor or a backend wait hiding lost work.
{
    package Local::Channel;
    sub _finish { $_[0]{finish} }
    sub _drain_future { $_[0]{drain} }
    sub _pump {}
    sub future  { Future->new }
}

sub controlled {
    my ($write, $read, $exit) = @_;
    my $channel = bless { mode => 'async', finish => $write, drain => $read }, 'Local::Channel';
    return bless { owner => $$, session => {
        backend => $channel, channels_in => [$channel], channels_out => [$channel],
        result => $exit, transport_failure => [],
    } }, 'Future::IO::Routine';
}

subtest 'normal finish, exit, and stop have an owner' => sub {
    my @pins;
    my $retain = Future->can('retain');
    no warnings qw(once redefine);
    local *Future::retain = sub {
        push @pins, scalar caller if caller eq 'Future::IO::Routine';
        goto &$retain;
    };
    my @events = map { Future->new } 1..3;
    my $r = controlled(@events);
    my @views = ($r->result_future, $r->stop);
    $events[2]->done;
    $events[0]->done;
    ok !$views[1]->is_ready, 'still draining output';
    $events[1]->done;
    is [map { $_->get } @views], [];
    undef $r;
    is \@pins, [], 'no self-retaining sources or callbacks';
};

subtest 'dropped owner with a pending drain and cancelled stop observer' => sub {
    my @events = map { Future->new } 1..3;
    my $r = controlled(@events);
    my ($cancel, $remaining) = ($r->stop, $r->stop);
    $cancel->cancel;
    my $root = $r->_session->{stop};
    weaken $root;
    undef $r;
    $events[2]->done;
    $events[1]->done;
    ok !$remaining->is_ready;
    $events[0]->done;
    ok $remaining->is_done, 'last observer sees the real completion';
    ok !defined $root, 'no orphaned root after completion';
};

subtest 'a discarded post-registration exception cannot abandon cleanup' => sub {
    my ($status, $wait) = (Future->new, Future->new);
    no warnings qw(once redefine);
    local *Future::IO::Routine::_Fork::launch = sub {
        return { launch_error => "gate failed\n", pid => 43, wait => $wait, status => $status };
    };
    my $error = dies { Future::IO::Routine->new(code => sub {}) };
    my $observer = $error->cleanup_future;
    my $source = $error->{cleanup};
    weaken $source;
    undef $error;
    $status->done(undef);
    ok !$observer->is_ready;
    $wait->done(0);
    ok $observer->is_done, 'cleanup continued without an exception owner';
    ok !defined $source, 'source released';
};

done_testing;
