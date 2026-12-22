use strict;
use warnings;
use Test2::V0;

for my $module (qw(Future::IO::Routine Future::IO::Channel)) {
    (my $file = "$module.pm") =~ s{::}{/}g;
    ok lives { require $file; $module->VERSION('0.002000') }, "load $module without a driver"
        or diag $@;
}
my $before = $Future::IO::IMPL;
my $ch = Future::IO::Channel->new;
is $Future::IO::IMPL, $before, 'channel creation leaves driver selection to the application';
ok !$INC{'IO/Async/Loop.pm'} && !$INC{'UV.pm'}, 'no implicit backend';

done_testing;
