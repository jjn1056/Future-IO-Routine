package Future::IO::Routine::_Backend;

use v5.24;
use strict;
use warnings;
use Carp qw(croak);
use Future 0.52;
use Future::IO 0.23;

our $VERSION = '0.002000';

sub new         { shift->_new(qw(poll sleep waitpid)) }
sub for_channel { shift->_new(qw(poll sleep)) }

sub _new {
    my ($class, @required) = @_;
    my $impl = $Future::IO::IMPL // 'Future::IO::_DefaultImpl';
    for my $op (@required) {
        my $method = $impl->can($op);
        croak "Future::IO implementation must support $op"
            if !$method || ($op eq 'waitpid' && $method == Future::IO::_DefaultImpl->can($op));
    }

    # Cloning this timer preserves the implementation's await method.
    my $prototype = Future::IO->sleep(0);
    croak 'Future::IO sleep failed: ' . scalar $prototype->failure if $prototype->is_failed;
    $prototype->cancel;
    return bless { prototype => $prototype }, $class;
}

sub future { $_[0]->{prototype}->new }

# A long-lived worker may outlast many observers. Install one callback
# per operation and unlink each cancelled observer immediately.
sub observe {
    my ($session, $name) = @_;
    my $source = $session->{$name};
    my $observer = $source->new;
    # On settled sources some Future::XS versions retain both sides of
    # without_cancel. Forward directly to the independent observer.
    if ($source->is_ready) {
        $source->on_ready($observer);
        return $observer;
    }

    my $waiters = $session->{observers}{$name};
    unless ($waiters) {
        $waiters = $session->{observers}{$name} = {};
        $source->on_ready(sub {
            my ($ready) = @_;
            for my $id (sort { $a <=> $b } keys %$waiters) {
                # An earlier callback may have cancelled this observer.
                my $observer = delete $waiters->{$id} or next;
                $ready->on_ready($observer);
            }
        });
    }
    my $id = ++$session->{next_observer};
    $waiters->{$id} = $observer;
    $observer->on_cancel(sub { delete $waiters->{$id} });
    return $observer;
}

1;
