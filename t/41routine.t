# Adapted from IO-Async 0.805 t/41routine.t by Paul Evans.
# 2026-12-21  Drive the tests with Future::IO in place of IO::Async::Loop.
# Distributed under the same terms as Perl itself.
use strict;
use warnings;
use Test2::V0;
use lib 't/lib';
use Driver;
use Future::IO;
use Future::IO::Channel;
use Future::IO::Routine;
alarm 30;

sub wait_for (&) {
    my ($ready) = @_;
    Future::IO->sleep(0.001)->get until $ready->();
}

sub wait_for_future { $_[0]->await }

sub test_with_model
{
   my ( $model ) = @_;

   {
      my $calls   = Future::IO::Channel->new;
      my $returns = Future::IO::Channel->new;

      my $routine = Future::IO::Routine->new(
         model => $model,
         channels_in  => [ $calls ],
         channels_out => [ $returns ],
         code => sub {
            while( my $args = $calls->recv ) {
               last if ref $args eq "SCALAR";

               my $ret = 0;
               $ret += $_ for @$args;
               $returns->send( \$ret );
            }
         },
         on_finish => sub {},
      );

      isa_ok( $routine, [ "Future::IO::Routine" ], "\$routine for $model model isa Future::IO::Routine" );

      is( $routine->model, $model, "\$routine->model for $model model" );

      $calls->send( [ 1, 2, 3 ] );

      my $f = wait_for_future $returns->recv;

      my $result = $f->get;
      is( ${$result}, 6, "Result for $model model" );

      $routine->stop->get;

   }

   {
      my $returned;
      my $return_routine = Future::IO::Routine->new(
         model => $model,
         code => sub { return 23 },
         on_return => sub { $returned = $_[1]; },
      );

      wait_for { defined $returned };

      is( $returned, 23, "on_return for $model model" );

      is( $return_routine->result_future->get, 23, 'Result from ->result_future of return' );

      my $died;
      my $die_routine = Future::IO::Routine->new(
         model => $model,
         code => sub { die "ARGH!\n" },
         on_die => sub { $died = $_[1]; },
      );

      wait_for { defined $died };

      is( $died, "ARGH!\n", "on_die for $model model" );

      is( $die_routine->result_future->failure, "ARGH!\n", 'Failure from ->result_future of die' );
   }

   {
      my $channel = Future::IO::Channel->new;

      my $finished;
      my $routine = Future::IO::Routine->new(
         model => $model,
         channels_in => [ $channel ],
         code => sub { while( $channel->recv ) { 1 } },
         on_finish => sub { $finished++ },
      );

      $channel->close;

      wait_for { $finished };
      pass( "Recv on closed channel for $model model" );
   }

   {
      my $channel = Future::IO::Channel->new;

      my $routine = Future::IO::Routine->new(
         model => $model,
         channels_out => [ $channel ],
         code => sub {
            $SIG{INT} = sub { $channel->send( \"SIGINT" ); die "SIGINT" };
            $channel->send( \"READY" );

            # Busy-wait so thread kill still works
            my $until = time() + 5;
            1 while time() < $until;
         },
      );

      my $f;
      $f = wait_for_future $channel->recv;

      is( ${ $f->get }, "READY", 'Routine is ready for SIGINT' );

      $routine->kill( "INT" );

      $f = wait_for_future $channel->recv;

      is( ${ $f->get }, "SIGINT", 'Routine caught SIGINT' );
   }
}

test_with_model("fork");

for my $model (qw(fork spawn)) {
      my $in  = Future::IO::Channel->new;
      my $out = Future::IO::Channel->new;

      my $routine = Future::IO::Routine->new(
         model => $model,
         module => "RoutineTester",
         func   => "test_routine",
         channels_in  => [ $in  ],
         channels_out => [ $out ],
         on_finish => sub {

         },
      );

      $in->send( \"value" );

      my $f = wait_for_future $out->recv;

      my $result = eval { $f->get };
      is( ${$result}, "VALUE", "Result for $model model via module+func" );

      $routine->stop->get;
}

# multiple channels in and out
{
   my $in1 = Future::IO::Channel->new;
   my $in2 = Future::IO::Channel->new;
   my $out1 = Future::IO::Channel->new;
   my $out2 = Future::IO::Channel->new;

   my $routine = Future::IO::Routine->new(
      channels_in  => [ $in1, $in2 ],
      channels_out => [ $out1, $out2 ],
      code => sub {
         while( my $op = $in1->recv ) {
            $op = $$op; # deref
            $out1->send( \"Ready $op" );
            my @args = @{ $in2->recv };
            my $result = $op eq "+" ? $args[0] + $args[1]
                                    : "ERROR";
            $out2->send( \$result );
         }
      },
      on_finish => sub { },
   );

   isa_ok( $routine, [ "Future::IO::Routine" ], '$routine isa Future::IO::Routine' );

   $in1->send( \"+" );

   my $status_f = wait_for_future $out1->recv;

   is( ${ $status_f->get }, "Ready +", '$status_f result midway through Routine' );

   $in2->send( [ 10, 20 ] );

   my $result_f = wait_for_future $out2->recv;

   is( ${ $result_f->get }, 30, '$result_f result at end of Routine' );

   $routine->stop->get;
}

# sharing a Channel between Routines
{
   my $channel = Future::IO::Channel->new;

   my $src_finished;
   my $src_routine = Future::IO::Routine->new(
      channels_out => [ $channel ],
      code => sub {
         $channel->send( [ some => "data" ] );
         return 0;
      },
      on_finish => sub { $src_finished++ },
      on_die => sub { die "source routine failed - $_[1]" },
   );

   my $sink_result;
   my $sink_routine = Future::IO::Routine->new(
      channels_in => [ $channel ],
      code => sub {
         my @data = @{ $channel->recv };
         return ( $data[0] eq "some" and $data[1] eq "data" ) ? 0 : 1;
      },
      on_return => sub { $sink_result = $_[1] },
      on_die => sub { die "sink routine failed - $_[1]" },
   );

   wait_for { $src_finished and defined $sink_result };

   is( $sink_result, 0, 'synchronous src->sink can share a channel' );
}

# Test that 'setup' works
SKIP: {

   my $channel = Future::IO::Channel->new;

   my $routine = Future::IO::Routine->new(
      model => "fork",
      setup => [
         env => { FOO => "Here is a random string" },
      ],

      channels_out => [ $channel ],
      code => sub {
         $channel->send( [ $ENV{FOO} ] );
         $channel->close;
         return 0;
      },
      on_finish => sub {},
   );

   my $f = wait_for_future $channel->recv;

   my $result = $f->get;
   is( $result->[0], "Here is a random string", '$result from Routine with modified ENV' );

   $routine->stop->get;
}

done_testing;
