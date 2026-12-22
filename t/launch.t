use strict;
use warnings;
use Test2::V0;
use Future::IO::Routine;
use Future::IO::Channel;

subtest 'validate launch without a backend or parent-side require' => sub {
    my $class = 'Future::IO::Routine';
    my @entry = (module => 'Local::Unloaded', func => 'run');
    my $setup = [env => { NAME => 'before' }, chdir => 'before'];
    my $launch = $class->_validate_launch(@entry, setup => $setup);
    $setup->[1]{NAME} = $setup->[3] = 'after';
    is $launch, { @entry, model => 'fork', setup => [env => { NAME => 'before' }, chdir => 'before'] },
        'snapshot of steps and environment';
    ok !exists $INC{'Local/Unloaded.pm'}, 'no module required';
    my %channels = (channels_in => [Future::IO::Channel->new], channels_out => [Future::IO::Channel->new]);
    is $class->_validate_launch(model => 'spawn', @entry, %channels), { model => 'spawn', @entry, %channels }, 'named spawn';
    my $code = sub {};
    my $fds = [\*STDERR];
    my $callback = $class->_validate_launch(code => $code, keep_fds => $fds);
    @$fds = ();
    is $callback, { model => 'fork', code => $code, keep_fds => [\*STDERR] }, 'copied handle list';
    for my $bad (
        [], ['model'], [model => 'thread', @entry], [model => undef, @entry],
        [code => $code, @entry], [code => undef, @entry], [module => 'Local'], [func => 'run'],
        [model => 'spawn', code => $code], [model => 'spawn', @entry, keep_fds => []],
        [model => 'spawn', @entry, setup => []], [@entry, bad => 1],
    ) {
        ok dies { $class->_validate_launch(@$bad) }, 'invalid option combination';
    }
    for my $bad (undef, [], '', '1run', 'Local/Run.pm', 'Local::::Run', "Local\n") {
        like dies { $class->_validate_launch(module => $bad, func => 'run') }, qr/module/, 'bad module';
        like dies { $class->_validate_launch(module => 'Local', func => $bad) }, qr/func/, 'bad function';
    }
    like dies { $class->_validate_launch(module => 'Local', func => 'Local::run') }, qr/func/, 'bare name only';
    for my $bad (undef, {}, [1 => 'keep'], ['env'], [env => []], [env => { bad => [] }],
                 [env => { bad => undef }], [env => { 'X=Y' => 1 }], [env => { name => "x\0y" }],
                 [chdir => undef], [chdir => []], [chdir => ''], [chdir => "a\0b"]) {
        like dies { $class->new(@entry, setup => $bad) }, qr/setup|env|chdir/, 'invalid setup before backend';
    }
};

done_testing;
