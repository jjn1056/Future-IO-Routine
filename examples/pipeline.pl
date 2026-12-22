use v5.40;
use Future;
use Future::IO;
use Future::IO::Channel;
use Future::IO::Routine;

Future::IO->load_best_impl;

my ($records, $codes, $report) = map { Future::IO::Channel->new } 1..3;

my $source = Future::IO::Routine->new(
    channels_out => [$records],
    code => sub ($out) {
        for my $line ('200 /', '404 /old', '200 /help', '503 /api', '200 /', '404 /old') {
            $out->send([$line]);
        }
        return 0;
    },
);
my $parse = Future::IO::Routine->new(
    channels_in  => [$records],
    channels_out => [$codes],
    code => sub ($in, $out) {
        while (my $row = $in->recv) {
            my ($code) = $row->[0] =~ /^(\d{3}) / or die "Invalid record: $row->[0]\n";
            $out->send([$code]);
        }
        return 0;
    },
);
my $count = Future::IO::Routine->new(
    channels_in  => [$codes],
    channels_out => [$report],
    code => sub ($in, $out) {
        my %counts;
        while (my $row = $in->recv) {
            ++$counts{$row->[0]};
        }
        $out->send(\%counts);
        return 0;
    },
);

my $summary = $report->recv;
my @stops = map { $_->stop } ($source, $parse, $count);
Future->wait_all(@stops)->get;
$_->get for @stops;
my $counts = $summary->get;
say "$_ $counts->{$_}" for sort keys %$counts;

__END__

=head1 NAME

pipeline.pl - Connect three workers and collect one status report

=head1 RUNNING THE EXAMPLE

From the distribution root, use Perl 5.40 or later and a Future::IO
backend with process support.

    perl -Ilib examples/pipeline.pl

    200 3
    404 2
    503 1

The first worker produces sample log records. The second extracts HTTP
status codes and the third counts them. Each intermediate channel is
an output of one worker and an input of the next. Once both ends are
attached the parent has no handle on that link.

The parent queues the final receive before starting shutdown, so C<stop>
leaves the report for that receiver. Check every stage before using
the counts. An upstream error can look like ordinary EOF downstream.

=cut
