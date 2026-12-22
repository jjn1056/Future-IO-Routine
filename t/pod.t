use strict;
use warnings;
use Test2::V0;
use Test::Pod 1.41 ();

Test::Pod::pod_file_ok($_) for Test::Pod::all_pod_files('lib');

done_testing;
