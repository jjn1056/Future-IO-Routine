use v5.24;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Channel;
use Future::IO::Routine;

local $SIG{ALRM} = sub { die "reader close timed out\n" };
alarm 20;

subtest 'an EOF observer leaves buffered messages for recv' => sub {
    my $out = Future::IO::Channel->new;
    my $r = Future::IO::Routine->new(
        channels_out => [$out],
        code => sub {
            $_[0]->send([$_]) for 1..2;
            return 0;
        },
    );
    is $r->result_future->get, 0, 'all output is waiting in the socket';
    my $eof = 0;
    $out->configure(on_eof => sub { ++$eof });
    is $eof, 0, 'no premature EOF';
    for (1..2) {
        my $f = $out->recv->await;
        is $f->is_done ? scalar $f->get : scalar $f->failure, [$_], "record $_ preserved";
    }
    is (($out->recv->await->failure)[1], 'eof', 'reached EOF');
    is $eof, 1, 'notified exactly once';
    $r->stop->get;
};

subtest 'closing a watched reader leaves the backend usable' => sub {
    for (1..3) {
        my ($in, $out) = map { Future::IO::Channel->new } 1..2;
        my $r = Future::IO::Routine->new(
            channels_in => [$in], channels_out => [$out],
            code => sub { $_[0]->recv; return 0 },
        );
        my $first = $out->recv(on_eof => sub { die "first callback died\n" });
        my $second = $out->recv;
        my $stop = $r->stop;
        like dies { $out->close }, qr/first callback died/, 'exception reaches caller';
        for my $f ($first, $second) {
            is $f->is_failed ? ($f->failure)[1] : 'pending', 'eof', 'receiver settled';
        }
        $r->result_future->get;
        $stop->get;
        Future::IO->sleep(0)->get;
        ok $stop->is_done, 'shutdown completed after the loop ran again';
    }
};

subtest 'an exception while stop consumes buffered output leaves a usable stop Future' => sub {
    my $out = Future::IO::Channel->new;
    my $r = Future::IO::Routine->new(
        channels_out => [$out],
        code => sub { $_[0]->send([1]); return 0 },
    );
    $r->result_future->get;
    $out->configure(on_eof => sub { die "stop callback died\n" });
    like dies { $r->stop }, qr/stop callback died/, 'propagated the exception';
    ok $r->stop->is_done, 'a fresh observer sees completed shutdown';
};

alarm 0;
done_testing;
