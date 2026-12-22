package RoutineFixture;

use strict;
use warnings;
use Cwd qw(getcwd);
use Fcntl qw(F_GETFD FD_CLOEXEC);
use IO::Handle ();

our $parent_state;
my @loaded = (getcwd(), @ENV{qw(FIO_PARENT FIO_EARLY FIO_FINAL)});

sub echo {
    die "Expected two channels\n" unless @_ == 2;
    my ($in, $out) = @_;
    STDOUT->autoflush(1);
    print STDOUT "worker stdout\n";
    print STDERR "worker stderr\n";

    my $value = $in->recv;
    eval { $out->send(['x' x 1024]) };
    die "Expected a frame size error\n" unless ref($@) eq 'Future::IO::Channel::EncodeError';
    $out->send([uc($value->[0]), $parent_state, $in->codec,
        map { [!!$_->{fh}->blocking, !!(fcntl($_->{fh}, F_GETFD, 0) & FD_CLOEXEC)] } $in, $out]);
    return 0;
}

sub paths {
    my @dirs = grep { !ref } @INC;
    $_[1]->send([@dirs[0, 1], scalar(grep { ref } @INC), [@ARGV]]);
    return 0;
}

sub settings { $_[1]->send(\@loaded); return 0 }

sub fail { die "entry threw\n" }

1;
