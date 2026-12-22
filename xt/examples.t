use v5.40;
use Test2::V0;
use File::Temp qw(tempdir);
use Test::Pod ();

local $SIG{ALRM} = sub { die "example timed out\n" };
alarm 60;
local $ENV{PERL_FUTURE_IO_IMPL} = $ENV{FIO_TEST_BACKEND} if $ENV{FIO_TEST_BACKEND};

sub run_example ($name, @args) {
    my $pid = open my $pipe, '-|';
    die "fork: $!" unless defined $pid;
    unless ($pid) {
        open STDERR, '>&', \*STDOUT or die "redirect: $!";
        exec $^X, '-Ilib', "examples/$name.pl", @args;
        die "exec: $!";
    }
    my $text = do { local $/; <$pipe> };
    close $pipe;
    return ($?, $text);
}

is [run_example('echo', 'hello', 'world')], [0, "Echo [hello]\nEcho [world]\nReceived 2 messages\n"],
    'echo and final count';

my $dir = tempdir(CLEANUP => 1);
my $file = "$dir/input";
open my $fh, '>:raw', $file or die "open: $!";
print {$fh} "abc\n" x 16_384, "last";
close $fh or die "close: $!";
is [run_example('progress', $file)],
    [0, "Read 65536 bytes\nRead 65540 bytes\nTotal 65540 bytes, 16384 newlines\n"],
    'incremental progress and final summary';
my ($rc, $error) = run_example('progress', "$dir/missing");
ok $rc, 'failed worker sets a nonzero exit status';
like $error, qr/Cannot open \Q$dir\E\/missing/, 'parent reports the worker diagnostic';
is [run_example('sqlite')],
    [0, "Committed 2 rows\nRolled back batch\nCommitted 1 row\nTotal 3 rows, 650 cents\n"],
    'rollback undoes the whole second batch and the same connection accepts more work';
is [run_example('pipeline')],
    [0, "200 3\n404 2\n503 1\n"], 'three workers exchange records and return a report';

Test::Pod::pod_file_ok($_) for sort glob 'examples/*.pl';
alarm 0;
done_testing;
