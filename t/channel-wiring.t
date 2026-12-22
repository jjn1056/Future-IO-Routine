use v5.24;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Channel;
use Future::IO::Routine;

alarm 30;

subtest 'no channel lists means no arguments and an exit code' => sub {
    my $task = Future::IO::Routine->new(code => sub { return @_ ? 99 : 23 });
    is [$task->result_future->get], [23], 'return without event handlers';
    $task->stop->get;
    for my $events ([], [on_finish => sub {}]) {
        like dies {
            Future::IO::Routine->new(model => 'spawn', module => 'RoutineTester',
                func => 'test_routine', @$events);
        }, qr/exactly one/;
    }
};

subtest 'validate the whole channel list before launching' => sub {
    my $ch = Future::IO::Channel->new;
    for my $invalid (
        [channels_in => $ch], [channels_out => [undef]],
        [channels_in => [$ch, $ch]], [channels_in => [$ch], channels_out => [$ch]],
    ) {
        like dies { Future::IO::Routine->new(code => sub {}, @$invalid) }, qr/channel/i;
    }
    for my $inputs ([], [$ch, Future::IO::Channel->new]) {
        like dies {
            Future::IO::Routine->new(model => 'spawn', module => 'RoutineTester',
                func => 'test_routine', channels_in => $inputs, channels_out => [Future::IO::Channel->new]);
        }, qr/exactly one/;
    }
};

subtest 'worker receives ordered objects and the parent can queue reads through close' => sub {
    my ($in, $out) = map { Future::IO::Channel->new(codec => 'Storable') } 1..2;
    my $r = Future::IO::Routine->new(
        channels_in => [$in], channels_out => [$out],
        code => sub {
            die "object mismatch\n" unless @_ == 2 && $_[0] == $in && $_[1] == $out;
            while (my $value = $in->recv) { $out->send($value) }
            return 0;
        },
    );
    like dies { $in->configure(on_recv => sub {}) }, qr/read channel/;
    like dies { $out->recv(on_recv => 1) }, qr/callback/;
    like $r->id, qr/^P\d+$/;
    my @values = map { [$_, 'x' x 500_000] } 1..3;
    my @reply = map { $out->recv } 1..3;
    my @writes = map { $in->send($_) } @values;
    $writes[1]->cancel;
    $r->stop->get;
    ok $writes[0]->is_done && $writes[1]->is_cancelled && $writes[2]->is_done;
    is [map { $_->is_done ? $_->get->[0] : $_->state } @reply], [1,2,3],
        'closing follows accepted messages and delivers all requested replies';
};

subtest 'downstream can start before upstream' => sub {
    my $ch = Future::IO::Channel->new;
    my $sink = Future::IO::Routine->new(
        channels_in => [$ch], code => sub { return $ch->recv->[0] },
    );
    my $source = Future::IO::Routine->new(
        channels_out => [$ch], code => sub { $ch->send([17]); return 0 },
    );
    like dies { $ch->send([19]) }, qr/set up/;
    is scalar $sink->result_future->get, 17;
    $source->stop->get;
    $sink->stop->get;
};

subtest 'a failed second launch leaves the first endpoint usable' => sub {
    my $ch = Future::IO::Channel->new;
    my $source = Future::IO::Routine->new(
        channels_out => [$ch], code => sub { $ch->send([27]); return 0 },
    );
    {
        no warnings 'redefine';
        local *Future::IO::Routine::_Fork::_start_child = sub { die "gate closed\n" };
        my $error = dies { Future::IO::Routine->new(channels_in => [$ch], code => sub {}) };
        like "$error", qr/gate closed/;
        $error->cleanup_future->get;
    }
    is scalar $ch->recv->get, [27];
    like dies { Future::IO::Routine->new(channels_in => [$ch], code => sub {}) }, qr/already in use/;
    $source->stop->get;
};

done_testing;
