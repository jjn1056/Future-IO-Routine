package Driver;

use strict;
use warnings;
use Test2::V0;
use Future::IO;
use Future::IO::Routine::_Backend;

sub import {
    my $requested = $ENV{FIO_TEST_BACKEND};
    for my $name (defined $requested ? ($requested) : qw(UV IOAsync AnyEvent KQueue)) {
        die "Invalid FIO_TEST_BACKEND '$name'\n" unless $name =~ /\A[A-Za-z]\w*\z/;
        my $package = "Future::IO::Impl::$name";
        local $@;
        my $loaded = eval {
            local $Future::IO::IMPL;
            require "Future/IO/Impl/$name.pm";
            $Future::IO::IMPL //= $package;
            Future::IO::Routine::_Backend->new;
            $Future::IO::IMPL;
        };
        if ($loaded) {
            $Future::IO::IMPL = $loaded;
            return;
        }
        die "Cannot use requested $package: $@" if defined $requested;
    }
    skip_all 'No supported Future::IO test driver installed';
}

1;
