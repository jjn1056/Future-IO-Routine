use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO::Routine;
use Future::IO::Channel;
use Storable ();

local $SIG{ALRM} = sub { die "prepared test timed out\n" };
alarm 20;

{
    package Local::NoPoll;
    sub sleep   { die 'unexpected timer' }
    sub waitpid { die 'unexpected process watch' }
}

subtest 'preflight is lazy and independent of worker launch' => sub {
    {
        local $Future::IO::IMPL = 'Local::NoPoll';
        like dies { Future::IO::Routine->_new_backend->future }, qr/poll/, 'reject missing capability';
        like dies { Future::IO::Routine->new(code => sub {}) }, qr/poll/, 'cannot launch on unsupported backend';
    }
    my $f = Future::IO::Routine->_new_backend->future;
    ok $f->isa('Future') && !$f->is_ready, 'pending backend Future before launch';
    my $timer = Future::IO->sleep(0.001)->on_done(sub { $f->done(42) });
    is $f->get, 42, 'get drives the selected backend';
};

subtest 'dispatch one snapshot to two workers' => sub {
    my $parent_encodes = 0;
    my $freeze = \&Storable::freeze;
    no warnings 'redefine';
    local *Storable::freeze = sub { ++$parent_encodes; $freeze->(@_) };
    my $encoder = Future::IO::Channel->new(codec => 'Storable');
    my $source = { n => 7 };
    my $packet = $encoder->encode($source);
    $source->{n} = 99;
    my $echo = sub {
        my ($in, $out) = @_;
        while (defined(my $message = $in->recv)) {
            $out->send($message);
        }
    };
    my (@inputs, @outputs);
    my @workers = map {
        push @inputs, Future::IO::Channel->new(codec => 'Storable');
        push @outputs, Future::IO::Channel->new(codec => 'Storable');
        Future::IO::Routine->new(code => $echo, channels_in => [$inputs[-1]], channels_out => [$outputs[-1]]);
    } 1..2;
    is $parent_encodes, 1, 'encoded once before dispatch';

    for my $r (@workers) {
        my ($in, $out) = (shift @inputs, shift @outputs);
        is [$in->send_encoded($packet)->get], [], 'accepted encoded write';
        is scalar $out->recv->get, { n => 7 }, 'submission snapshot';
        $in->close->get;
        is (($out->recv->await->failure)[1], 'eof', 'only one frame written');
        is (($in->send_encoded($packet)->failure)[1], 'stopped', 'respects finish');
        is [$r->stop->get], [], 'clean shutdown';
    }
    is $parent_encodes, 1, 'no dispatch encoding';
};

alarm 0;
done_testing;
