use strict;
use warnings;
use Test2::V0;
use Future::IO;
use Socket qw(AF_UNIX SOCK_STREAM SOL_SOCKET SO_SNDBUF);
use Future::IO::Channel;
use Future::IO::Routine::_Backend;
use lib 't/lib';
use Driver;

local $SIG{ALRM} = sub { die "pressure test timed out\n" };
alarm 30;
my $backend = Future::IO::Routine::_Backend->new;
sub pair_of_channels {
    socketpair(my $r, my $w, AF_UNIX, SOCK_STREAM, 0) or die "socketpair: $!";
    setsockopt($w, SOL_SOCKET, SO_SNDBUF, pack('i', 16384)) or die "setsockopt: $!";
    my ($in, $out) = map { Future::IO::Channel->new } 1..2;
    $in->setup_async_mode(read_handle => $r, backend => $backend);
    $out->setup_async_mode(write_handle => $w, backend => $backend);
    return ($in, $out);
}

subtest 'an abandoned write still owns its place in the stream' => sub {
    my ($in, $out) = pair_of_channels();
    my $send = $out->send(['x' x 2_097_152]);
    Future::IO->sleep(0.01)->get;
    ok !$send->is_ready, 'timer fired while the peer withheld reads';
    $send->cancel;
    my $overlap = $out->send(['next']);
    ok !$overlap->is_ready, 'second write waits for first';
    my @received = ($in->recv->get);
    is [$overlap->get], [], 'next send completed';
    push @received, $in->recv->get;
    is \@received, [['x' x 2_097_152], ['next']], 'wire order survived cancellation';
    $out->close->get;
    is (($in->recv->await->failure)[1], 'eof', 'only two frames');
};

subtest 'finish flushes an accepted write before closing' => sub {
    my ($in, $out) = pair_of_channels();
    my $read = $in->recv;
    my $send = $out->send(['y' x 2_097_152]);
    my $finish = $out->close;
    ok !$finish->is_ready, 'still flushing';
    $finish->cancel;
    my $again = $out->close;
    is (($out->send([0])->failure)[1], 'stopped', 'closed to new sends');
    is length($read->get->[0]), 2_097_152, 'concurrent read received whole message';
    is [$send->get, $again->get], [], 'flushed and finished';
    is (($in->recv->await->failure)[1], 'eof', 'EOF after final frame');
};

subtest 'a send callback can start a second send then finish' => sub {
    my ($in, $out) = pair_of_channels();
    my ($second, $finish);
    my $first = $out->send(['a' x 2_097_152])->on_done(sub {
        $second = $out->send(['b' x 2_097_152]);
        $finish = $out->close;
    });
    is length($in->recv->get->[0]), 2_097_152, 'first frame';
    ok !$finish->is_ready, 'second frame still owns the slot' or return;
    is length($in->recv->get->[0]), 2_097_152, 'second frame';
    is [$first->get, $second->get, $finish->get], [], 'both flushed';
};

subtest 'a broken peer fails both send and finish' => sub {
    my ($in, $out) = pair_of_channels();
    my $send = $out->send(['z' x 2_097_152]);
    my $finish = $out->close;
    undef $in;
    is (($send->await->failure)[1], 'io', 'write failed');
    is (($finish->await->failure)[1], 'io', 'finish failed');
};

alarm 0;
done_testing;
