use v5.40;
use Future::IO;
use Future::IO::Channel;
use Future::IO::Routine;

Future::IO->load_best_impl;

my $requests = Future::IO::Channel->new;
my $replies  = Future::IO::Channel->new;
my $routine = Future::IO::Routine->new(
    channels_in  => [$requests],
    channels_out => [$replies],
    code => sub ($in, $out) {
        my $count = 0;
        while (my $message = $in->recv) {
            $out->send($message);
            ++$count;
        }
        $out->send(["Received $count messages"]);
        return 0;
    },
);

for my $text (@ARGV ? @ARGV : ('hello', 0, '')) {
    $requests->send([$text])->get;
    say 'Echo [', $replies->recv->get->[0], ']';
}
$requests->close->get;
say $replies->recv->get->[0];
$routine->stop->get;

__END__

=head1 NAME

echo.pl - Exchange messages with a forked worker

=head1 RUNNING THE EXAMPLE

Use Perl 5.40 or later on a system with C<fork>. Install the distribution's
dependencies and a L<Future::IO> backend with C<poll>, C<sleep> and
C<waitpid> support. From the Future-IO-Routine directory, try

    perl -Ilib examples/echo.pl hello world

    Echo [hello]
    Echo [world]
    Received 2 messages

Each argument is a separate message. Run without arguments to see how
the worker handles zero and the empty string. Closing the input tells the worker
there are no more messages. It sends the count before closing its output.

=head1 CHOOSING A BACKEND

The script calls L<Future::IO/load_best_impl>. Set C<PERL_FUTURE_IO_IMPL> to try a particular backend first.
For example, if you have only IO::Async installed, use the second command.

    PERL_FUTURE_IO_IMPL=UV perl -Ilib examples/echo.pl hello world
    PERL_FUTURE_IO_IMPL=IOAsync perl -Ilib examples/echo.pl hello world

An application with an event loop can omit C<load_best_impl> and use
the implementation selected at startup.

=cut
