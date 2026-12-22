# Adapted from IO-Async 0.805 t/RoutineTester.pm by Paul Evans.
# 2026-12-21  Rename t::RoutineTester to RoutineTester for use from t/lib.
# Distributed under the same terms as Perl itself.
package RoutineTester;

use v5.14;
use warnings;

sub test_routine
{
   my ( $in, $out ) = @_;

   while( my $ref = $in->recv ) {
      my $value = $$ref;
      $out->send( \ uc $value );
   }
}

0x55AA;
