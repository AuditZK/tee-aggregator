#!/usr/bin/env bash
# check-comment-figures.sh: refuse account figures and incident details in comments.
#
# The repository is public, so comments and tests describe the mechanism,
# never what an account held or when a given customer hit a defect. This scans
# the comments of Go, shell and SQL files and flags:
#   - a money amount: $1,234, $12345, $12k, 12 345.67, €12,345, 1,234 USDT,
#     -1,234 or +1,234;
#   - an order of magnitude: ±15k, ~3k USDT, ≈2M, ±12,345, 12k EUR;
#   - an ISO date in a comment paragraph that also speaks of an incident or a
#     person (observed, incident, customer, user, signup, seen, measured, prod…).
# A figure or date that is deliberately illustrative says so with the word
# "synthetic" on the same line; any other exception goes in @allow below, one
# commented line each.
#
# Usage: scripts/check-comment-figures.sh [path...]
#   (default: cmd internal pkg scripts migrations; exit 1 and the offending lines on a hit)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ $# -eq 0 ]]; then
	set -- cmd internal pkg scripts migrations
fi

perl - "$@" <<'PERL'
use strict;
use warnings;
use utf8;
use File::Find;
binmode STDOUT, ':encoding(UTF-8)';

my @figure = (
	qr/\$[0-9]{1,3}(?:,[0-9]{3})+/,
	qr/\$[0-9]{5,}/,
	qr/\$[0-9]+(?:\.[0-9]+)?[kKM]\b/,
	qr/\b[0-9]{1,3}[ \x{a0}\x{202f}][0-9]{3}\.[0-9]{2}\b/,
	qr/[€£][0-9]{1,3}(?:,[0-9]{3})+|[€£][0-9]{5,}|[€£][0-9]+(?:\.[0-9]+)?[kKM]\b/,
	qr/[±~≈]\s?[\$€£]?[0-9]+(?:[.,][0-9]+)?[kKM]\b/,
	qr/±\s?[\$€£]?[0-9]{1,3}(?:,[0-9]{3})+/,
	qr/\b[0-9]+(?:\.[0-9]+)?\s?[kKM]\s?(?:USD[TC]?|EUR|GBP|CHF|BTC|ETH)\b/,
	qr/\b(?:USD[TC]?|EUR|GBP|CHF)\s?[0-9]+(?:\.[0-9]+)?[kKM]\b/,
	qr/\b[0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?\s?(?:USD[TC]?|EUR|GBP|CHF)\b/,
	qr/(?:^|[\s("'])[+−-][0-9]{1,3}(?:,[0-9]{3})+(?:\.[0-9]+)?\b/,
);
my $date = qr/\b20[0-9]{2}-[0-9]{2}-[0-9]{2}\b/;
my $context = qr/\b(?:observed|incident|customers?|users?|signups?|signed up|seen|measured|wrote in|prod|production|audit)\b/i;
my $self = 'scripts/check-comment-figures.sh';
my @allow = (
	qr{^internal/connector/hyperliquid\.go:.*2026-05-23 HL network upgrade}, # a public venue change, not an account fact
);

my @files;
find({ no_chdir => 1, wanted => sub {
	return unless -f $_ && /\.(?:go|sh|sql)$/;
	(my $p = $File::Find::name) =~ s{\\}{/}g;
	push @files, $p unless $p eq $self;
} }, @ARGV);

my $hits = 0;
my %seen;
sub report {
	my ($f, $n, $t) = @_;
	$t =~ s/^\s+//;
	my $hit = "$f:$n: $t";
	return if $seen{"$f:$n"}++ || grep { $hit =~ $_ } @allow;
	print "$hit\n";
	$hits++;
}

for my $f (sort @files) {
	open(my $fh, '<:encoding(UTF-8)', $f) or die "open $f: $!";
	my @para;
	my $flush = sub {
		my $text = join(' ', map { $_->[1] } @para);
		if ($text =~ $context) {
			for my $l (@para) {
				report($f, $l->[0], $l->[2]) if $l->[1] =~ $date && $l->[1] !~ /synthetic/i;
			}
		}
		@para = ();
	};
	my $n = 0;
	while (my $line = <$fh>) {
		$n++;
		chomp $line;
		$line =~ s/\r$//;
		my $c;
		if ($f =~ /\.go$/) { ($c) = $line =~ m{//(.*)}; }
		elsif ($f =~ /\.sh$/) { ($c) = $line =~ /^\s*#(?!!)(.*)/; }
		else { ($c) = $line =~ /--(.*)/; }
		if (!defined $c || $c =~ /^\s*$/) { $flush->(); next; }
		push @para, [$n, $c, $line];
		next if $c =~ /synthetic/i;
		for my $re (@figure) {
			if ($c =~ $re) { report($f, $n, $line); last; }
		}
	}
	$flush->();
	close $fh;
}
if ($hits) {
	print STDERR "account figures or incident details in comments: describe the mechanism, or mark an illustrative value \"synthetic\"\n";
	exit 1;
}
PERL
