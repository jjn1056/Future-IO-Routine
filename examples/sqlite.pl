use v5.40;
use Future::IO;
use Future::IO::Channel;
use Future::IO::Routine;

Future::IO->load_best_impl;

my $requests = Future::IO::Channel->new;
my $replies  = Future::IO::Channel->new;
my $worker = Future::IO::Routine->new(
    channels_in  => [$requests],
    channels_out => [$replies],
    code => sub ($in, $out) {
        require DBI;
        my $db = DBI->connect('dbi:SQLite:dbname=:memory:', '', '', {
            RaiseError => 1, PrintError => 0, AutoCommit => 1,
        });
        $db->do('CREATE TABLE sales (id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)');
        my $insert = $db->prepare('INSERT INTO sales (id, cents) VALUES (?, ?)');
        while (my $batch = $in->recv) {
            $db->begin_work;
            my $ok = eval {
                $insert->execute(@$_) for @$batch;
                $db->commit;
                1;
            };
            if (!$ok) {
                my $error = $@;
                $db->rollback;
                $out->send({ error => "$error" });
                next;
            }
            $out->send({ committed => scalar @$batch });
        }
        my ($rows, $cents) = $db->selectrow_array('SELECT COUNT(*), SUM(cents) FROM sales');
        $db->disconnect;
        $out->send({ rows => $rows, cents => $cents });
        return 0;
    },
);

sub reply () {
    my $next = $replies->recv->await;
    $worker->stop->get if $next->is_failed;
    return $next->get;
}

for my $batch (
    [[1, 200], [2, 300]],
    [[3, 900], [1, 100]],   # Duplicate id 1 rolls back id 3 as well
    [[3, 150]],
) {
    $requests->send($batch)->get;
    my $result = reply();
    if (my $error = $result->{error}) {
        die $error unless $error =~ /UNIQUE constraint failed/;
        say 'Rolled back batch';
        next;
    }
    say "Committed $result->{committed} ", $result->{committed} == 1 ? 'row' : 'rows';
}
$requests->close->get;
my $total = reply();
$worker->stop->get;
say "Total $total->{rows} rows, $total->{cents} cents";

__END__

=head1 NAME

sqlite.pl - Run a series of transactions on one worker-owned connection

=head1 RUNNING THE EXAMPLE

Use Perl 5.40 or later and a Future::IO backend with process support.
The SQLite modules are only needed for this example.

    cpanm DBI DBD::SQLite
    perl -Ilib examples/sqlite.pl

    Committed 2 rows
    Rolled back batch
    Committed 1 row
    Total 3 rows, 650 cents

The child opens an in-memory database after the fork. Each request is a
batch of sale IDs and amounts in cents. The second batch inserts a new
row, then hits a duplicate primary key. Rolling back frees ID 3 for the
third batch. The parent waits for one reply per batch, then closes input
to request totals. No database handle or statement crosses the channel.

=cut
