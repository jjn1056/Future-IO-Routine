use v5.40;
use Future::IO;
use Future::IO::Channel;
use Future::IO::Routine;

Future::IO->load_best_impl;

my $file = shift // die "Usage: $0 FILE\n";
my $updates = Future::IO::Channel->new;
my $worker = Future::IO::Routine->new(
    channels_out => [$updates],
    code => sub ($out) {
        open my $fh, '<:raw', $file or die "Cannot open $file: $!\n";
        my ($bytes, $lines) = (0, 0);
        while (1) {
            my $n = read $fh, my $chunk, 65_536;
            die "Cannot read $file: $!\n" unless defined $n;
            last unless $n;
            $bytes += $n;
            $lines += $chunk =~ tr/\n//;
            $out->send({ bytes => $bytes });
        }
        close $fh or die "Cannot close $file: $!\n";
        $out->send({ bytes => $bytes, newlines => $lines });
        return 0;
    },
);

$| = 1;
while (1) {
    my $next = $updates->recv->await;
    last if $next->is_failed && ($next->failure)[1] eq 'eof';
    my $update = $next->get;
    if (exists $update->{newlines}) {
        say "Total $update->{bytes} bytes, $update->{newlines} newlines";
    }
    else {
        say "Read $update->{bytes} bytes";
    }
}
$worker->stop->get;

__END__

=head1 NAME

progress.pl - Report progress while a child reads a file

=head1 RUNNING THE EXAMPLE

From the distribution root, use Perl 5.40 or later and a Future::IO
backend with process support. Try a file larger than 64 KiB to see
several progress reports.

    perl -Ilib examples/progress.pl README.md
    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/progress.pl README.md

The child reads raw bytes in chunks. Only the counts cross the channel.
A trailing line without a newline contributes bytes and no newline.
The parent reads through EOF and checks C<stop> for a worker exception.
Pass a missing file to see how the open error reaches the parent.

=cut
