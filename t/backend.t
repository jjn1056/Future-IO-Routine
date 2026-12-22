use strict;
use warnings;
use Test2::V0;
use Future;
use Future::IO;
use Future::IO::Routine::_Backend;

{
    package Local::NoPoll;
    sub sleep   { die 'unexpected timer' }
    sub waitpid { die 'unexpected process watch' }
}
{
    package Local::Stub;
    our @ISA = ('Future::IO::_DefaultImpl');
}
{
    package Local::Timer;
    our @ISA = ('Future');
}
{
    package Local::Capable;
    our $timer;
    sub poll    { die 'unexpected poll' }
    sub waitpid { die 'unexpected process watch' }
    sub sleep {
        die 'expected a zero-delay timer' if $_[1] != 0;
        return $timer = Local::Timer->new;
    }
}

subtest 'validate the selected implementation before launch' => sub {
    local $Future::IO::IMPL = 'Local::NoPoll';
    like dies { Future::IO::Routine::_Backend->new }, qr/poll/, 'missing operation';
    for my $impl (undef, 'Future::IO::_DefaultImpl', 'Local::Stub') {
        $Future::IO::IMPL = $impl;
        like dies { Future::IO::Routine::_Backend->new }, qr/waitpid/, 'no real waitpid';
    }
};

subtest 'packages and objects supply an awaitable prototype' => sub {
    for my $impl ('Local::Capable', bless({}, 'Local::Capable')) {
        local $Future::IO::IMPL = $impl;
        my $backend = Future::IO::Routine::_Backend->new;
        ok $Local::Capable::timer->is_cancelled, 'cancelled the timer';
        my ($one, $two) = ($backend->future, $backend->future);
        isa_ok $one, 'Local::Timer';
        ok !$one->is_ready, 'pending';
        $one->cancel;
        ok !$two->is_ready, 'independent observers';
    }
};

subtest 'a standalone channel needs no process watcher' => sub {
    require Future::IO::Channel;
    {
        package Local::Streams;
        sub sleep { Future->new }
        sub poll { die 'unexpected poll' }
    }
    local $Future::IO::IMPL = 'Local::Streams';
    pipe(my $reader, my $writer) or die "pipe: $!";
    my $ch = Future::IO::Channel->new;
    ok lives { $ch->setup_async_mode(read_handle => $reader) }, 'can use stream operations';
    $ch->close;
    like dies { Future::IO::Routine::_Backend->new }, qr/waitpid/, 'process launch still requires waitpid';
};


done_testing;
