# Disable debug package (Go binaries are statically linked)
%global debug_package %{nil}

# Go import path
%global goipath         github.com/IONIS-AI/ionis-apps

Name:           ionis-apps
Version:        4.32.2
Release:        1%{?dist}
Summary:        High-performance WSPR/Solar data ingestion tools for ClickHouse

License:        GPL-3.0-or-later
URL:            https://github.com/IONIS-AI/ionis-apps
Source0:        https://github.com/IONIS-AI/%{name}/archive/refs/tags/v%{version}.tar.gz#/%{name}-%{version}.tar.gz

# Architecture-specific (Go compiles to native binaries)
ExclusiveArch:  x86_64 aarch64

Obsoletes:      ki7mt-ai-lab-apps < 3.0.0
Provides:       ki7mt-ai-lab-apps

# Build requirements
BuildRequires:  golang >= 1.26
BuildRequires:  systemd-rpm-macros
BuildRequires:  git
BuildRequires:  make

# Runtime requirements
Requires:       ionis-core >= 4.12.0
Requires:       %{name}-wspr = %{version}-%{release}
Requires:       %{name}-solar = %{version}-%{release}
Requires:       %{name}-contest = %{version}-%{release}
Requires:       %{name}-pskr = %{version}-%{release}
# POTA collection was retired (not needed for IONIS-AI): an upgrade removes the old subpackage.
Obsoletes:      %{name}-pota < %{version}-%{release}

%description
High-performance Go applications for IONIS WSPR (Weak Signal
Propagation Reporter) and Solar flux data processing. Optimized for
10+ billion row datasets with ClickHouse backend.

Ingestion tools use ch-go native protocol with LZ4 compression.

%package wspr
Summary:        WSPR data processing tools
Requires:       %{name} = %{version}-%{release}
BuildRequires:  systemd-rpm-macros
%{?systemd_requires}
Obsoletes:      ki7mt-ai-lab-apps-wspr < 3.0.0
Provides:       ki7mt-ai-lab-apps-wspr = %{version}-%{release}

%description wspr
WSPR (Weak Signal Propagation Reporter) data processing applications:

- wspr-download:       Parallel archive downloader from wsprnet.org; the archives are wspr-reload inputs
- wspr-live-download: Fetch spots from wspr.live/wsprdaemon to dated .jsonl.gz files
- wspr-live-ingest:   Load those files into wspr.bronze with ingest_log watermark, by the
                       reload's rules (frequency in Hz, source 'wspr.live daily')
- wsprdaemon-download: Fetch WsprDaemon's spots and noise, one settled day per request
- wsprdaemon-ingest:  Load WsprDaemon's daily Parquet files (spots, noise) as served
- wspr-reload:        Rebuild wspr.bronze from the archive, refetched and daily wspr.live
                       files and the 2026-05 export, by the spec merge rule, into a new table

wspr-reload builds wspr.bronze's history and wspr-live-ingest adds each day: they are its only
writers. wspr-backfill, which fetched and inserted in one step with no file kept, was removed;
wspr-turbo, wspr-shredder and wspr-parquet-native, which wrote the old shape (whole MHz), were
retired with the reload. wsprnet's monthly CSV
export has dropped most spots in the first ~10 minutes of every hour since
2023-10-16, and stopped publishing entirely on 2026-05-25. wspr-download is
retained for the day the archives return, but the export defect is a separate,
unfixed fault, so the CSV path is no longer authoritative.

All ingestion tools use ch-go native protocol with LZ4 compression.

%package solar
Summary:        Solar flux data processing tools
Requires:       %{name} = %{version}-%{release}
# solar.hp30_bronze and the five solar.*_versions tables (src/54-solar_asof_versions.sql).
Requires:       ionis-core >= 4.14.0
# goes-xrs-ingest reads NCEI's netCDF-4 files with Unidata's ncdump (EPEL). Nothing links it.
Requires:       netcdf
Obsoletes:      ki7mt-ai-lab-apps-solar < 3.0.0
Provides:       ki7mt-ai-lab-apps-solar = %{version}-%{release}

%description solar
Solar and geomagnetic data processing applications:
- solar-{kp,sfi,ssn}-download/-ingest: one bronze table per source, each from its
  definitive archive, run by the solar-*-refresh timers
- goes-xrs-download/-ingest: GOES X-ray 1-minute archive from NOAA NCEI, every
  GOES-R satellite from 2017, read with ncdump (netcdf, EPEL)
- solar-download:     SWPC nowcast JSON, the inputs of solar-live-update
- solar-live-update:  Now-Casting live conditions updater (15-min timer)
- dscovr-ingest:      DSCOVR L1 solar wind, live RTSW feed (Bz, Bt, speed, density, temp)
- dscovr-archive-download/-ingest: NOAA NCEI DSCOVR archive, 2016-07-26 on, plasma
  and magnetometer 1-minute averages, one bronze table per product

%package contest
Summary:        Contest and RBN data processing tools
Requires:       %{name} = %{version}-%{release}
Obsoletes:      ki7mt-ai-lab-apps-contest < 3.0.0
Provides:       ki7mt-ai-lab-apps-contest = %{version}-%{release}

%description contest
Contest log and Reverse Beacon Network data processing applications:
- contest-download:  CQ/ARRL public Cabrillo logs, what the listings added (weekly, one request per 3 s)
- contest-ingest:    Cabrillo V2/V3 parser → ClickHouse (225.7M QSOs from 475K files)
- rbn-download:      RBN daily ZIP archive downloader (2009-present)
- rbn-ingest:        RBN ZIP→CSV→ClickHouse ingester (2.18B rows in 3m32s)

All ingesters support --full, --prime, and --dry-run modes with watermark
tracking via ingest_log tables for safe incremental cron-based loading.
All ingestion tools use ch-go native protocol with LZ4 compression.

%package pskr
Summary:        PSK Reporter real-time data collector
Requires:       %{name} = %{version}-%{release}

%description pskr
PSK Reporter data collection and ingestion tools:
- pskr-capture:    MQTT capture of every message exactly as received (TLS, events recorded)
- pskr-capture-ingest: capture files into pskr.capture_bronze, every line a row
                   Writes gzip JSONL to disk with hourly rotation.
                   Forward-only collection from mqtt.pskreporter.info.

%prep
%autosetup -n %{name}-%{version}

%build
make all VERSION=%{version}

%install
make install DESTDIR=%{buildroot} PREFIX=%{_prefix}

# systemd units. Historically every unit on the fleet was hand-copied into
# /etc/systemd/system and owned by no package — `rpm -qf` on wspr-download.service
# returns "not owned by any package", so upgrades never touched it and removal would
# have orphaned it. Packaging them here starts closing that: the units travel with the
# binary they invoke, and a version bump can no longer leave a unit pointing at a flag
# the new binary does not accept.
# Accounts the units run as (systemd-sysusers), created at install by %post below.
# Site paths. The binaries carry none -- see config/paths.conf for why -- so this
# file is what makes the units work on a given host. %config(noreplace) below, so an
# upgrade never overwrites an operator's values.
install -p -m 0644 config/paths.conf %{buildroot}%{_sysconfdir}/%{name}/paths.conf

install -d -m 0755 %{buildroot}%{_sysusersdir}
install -p -m 0644 systemd/ionis-apps.sysusers %{buildroot}%{_sysusersdir}/ionis-apps.conf
install -d -m 0755 %{buildroot}%{_tmpfilesdir}
install -p -m 0644 systemd/ionis-apps.tmpfiles %{buildroot}%{_tmpfilesdir}/ionis-apps.conf
# Which units start enabled. %%systemd_post consults presets, and with none shipped every
# unit fell to the distribution default of disabled: the per-source solar refresh timers
# were installed on 2026-09-22 and never ran (IONIS-AI/ionis-apps#34).
install -d -m 0755 %{buildroot}%{_presetdir}
install -p -m 0644 systemd/ionis-apps.preset %{buildroot}%{_presetdir}/90-ionis-apps.preset

# The list the post scriptlet checks for shadowing, DERIVED from the same systemd/ directory the
# install section reads below. The first was hand-maintained and had drifted before shipping — 14
# units named, 23 installed, and the two it covered were the two visible on one host. A list
# that must agree with another list, and fails quietly when it does not, is the exact shape
# #183 exists to abolish; it does not belong inside the mechanism enforcing it.
install -d -m 0755 %{buildroot}%{_datadir}/%{name}
ls systemd/*.service systemd/*.timer | xargs -n1 basename > %{buildroot}%{_datadir}/%{name}/units.list

install -d -m 0755 %{buildroot}%{_unitdir}
install -p -m 0644 systemd/solar-kp-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-kp-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-sfi-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-sfi-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-ssn-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-ssn-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-hp30-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-hp30-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-versions.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-versions.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/goes-xrs-refresh.service   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/goes-xrs-refresh.timer     %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-download.service       %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-download.timer         %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-live-download.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-live-download.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-live-ingest.service   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wspr-live-ingest.timer     %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wsprdaemon-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/wsprdaemon-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/lake-sync.service              %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/lake-sync.timer                %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/dscovr-ingest.service          %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/dscovr-archive-refresh.service %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/dscovr-archive-refresh.timer   %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/dscovr-ingest.timer            %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-live-update.service      %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/solar-live-update.timer        %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/rbn-download.service           %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/contest-refresh.service        %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/contest-refresh.timer          %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/rbn-download.timer             %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/rbn-ingest.service             %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/rbn-ingest.timer               %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/pskr-capture.service           %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/pskr-capture-ingest.service    %{buildroot}%{_unitdir}/
install -p -m 0644 systemd/pskr-capture-ingest.timer      %{buildroot}%{_unitdir}/

%files
%config(noreplace) %{_sysconfdir}/%{name}/paths.conf
%{_sysusersdir}/ionis-apps.conf
%{_tmpfilesdir}/ionis-apps.conf
%{_presetdir}/90-ionis-apps.preset
%{_datadir}/%{name}/units.list
%license COPYING
%doc README.md
%dir %{_datadir}/%{name}
%dir %{_sysconfdir}/%{name}
%{_bindir}/db-validate
# Not in the preset: a host enables lake-sync.timer once its lake is mounted (fleet-ops).
%{_bindir}/lake-sync
%{_unitdir}/lake-sync.service
%{_unitdir}/lake-sync.timer

# The accounts the units run as. Creating them here rather than in a playbook is what makes
# a rebuilt host complete from packages alone — the property #183 is about. Idempotent:
# systemd-sysusers leaves an existing account alone, so this never fights the playbook that
# created them first (KI7MT/fleet-ops#183).
%post
systemd-sysusers %{_sysusersdir}/ionis-apps.conf >/dev/null 2>&1 || :
systemd-tmpfiles --create %{_tmpfilesdir}/ionis-apps.conf >/dev/null 2>&1 || :

# WARN, NEVER DELETE, when a unit this package installs is shadowed by a hand-placed file in
# /etc/systemd/system. That file wins, silently: dnf succeeds, `systemctl status` is green, and
# the host keeps running the OLD unit — which on this lab's control node still says User=ki7mt.
#
# Removing files in /etc that this package does not own is the helpfulness that eventually
# deletes something someone meant to keep, so this only says so (Watson, KI7MT/fleet-ops#183).
#
# The list is generated at build time from systemd/, so adding a unit cannot leave a gap here.
# (Section names are avoided in these comments: rpm expands them and reads them as sections.)
# The second test matters: a subpackage may not be installed, and warning about a file that
# shadows nothing would train people to ignore this.
if [ -r %{_datadir}/%{name}/units.list ]; then
    while read -r u; do
        [ -n "$u" ] || continue
        if [ -e "%{_unitdir}/$u" ] && [ -e "/etc/systemd/system/$u" ]; then
            echo "ionis-apps: WARNING /etc/systemd/system/$u shadows the packaged unit; systemd uses the /etc copy." >&2
            echo "ionis-apps:          remove it and run 'systemctl daemon-reload' to use the packaged version." >&2
        fi
    done < %{_datadir}/%{name}/units.list
fi

# lake-sync.timer is opt-in (not preset), but once a host has enabled it, removal stops and
# disables it with the package, and an upgrade restarts it, as for contest-refresh.timer.
%preun
%systemd_preun lake-sync.timer lake-sync.service

%postun
%systemd_postun_with_restart lake-sync.timer

%files wspr
%{_bindir}/wspr-download
%{_bindir}/wspr-live-download
%{_bindir}/wspr-live-ingest
%{_bindir}/wsprdaemon-download
%{_bindir}/wsprdaemon-ingest
%{_bindir}/wspr-reload
%{_unitdir}/wspr-download.service
%{_unitdir}/wspr-download.timer
%{_unitdir}/wspr-live-download.service
%{_unitdir}/wspr-live-download.timer
%{_unitdir}/wspr-live-ingest.service
%{_unitdir}/wspr-live-ingest.timer
%{_unitdir}/wsprdaemon-refresh.service
%{_unitdir}/wsprdaemon-refresh.timer

# wspr-turbo wrote wspr.bronze in the old shape (whole MHz) and dropped a month's partition when
# its archive grew, which would delete the reload's rows. Its files leave with this package; stop
# and disable its timer first, while the unit file still exists, or the enable link is left dangling.
%pre wspr
if [ $1 -gt 1 ]; then
    systemctl --no-reload disable --now wspr-turbo.timer wspr-turbo.service >/dev/null 2>&1 || :
fi
# A first install: %%posttrans applies the presets (see %%posttrans wspr).
[ $1 -eq 1 ] && touch /run/ionis-apps-wspr-fresh || :
# A timer an upgrade adds: noted while its unit file is still absent, preset and started in
# %%posttrans. A timer the host already had keeps whatever the operator set.
if [ $1 -gt 1 ]; then
    for t in wsprdaemon-refresh.timer; do
        [ -e %{_unitdir}/$t ] || touch /run/ionis-apps-wspr-new-$t
    done
fi

%post wspr
%systemd_post wspr-download.timer wspr-live-download.timer wspr-live-ingest.timer wsprdaemon-refresh.timer

# In %%posttrans, not %%post: ionis-apps and its subpackages require each other, so rpm may run a
# subpackage's %%post before 90-ionis-apps.preset is on disk, and a preset then reads the old file
# or none (4.20.0 left its two new solar timers disabled that way, and a first install left every
# subpackage timer disabled). %%posttrans runs after every package of the transaction is installed.
%posttrans wspr
if [ -e /run/ionis-apps-wspr-fresh ]; then
    systemctl daemon-reload >/dev/null 2>&1 || :
    systemctl preset wspr-download.timer wspr-live-download.timer wspr-live-ingest.timer wsprdaemon-refresh.timer >/dev/null 2>&1 || :
    rm -f /run/ionis-apps-wspr-fresh
fi
for t in wsprdaemon-refresh.timer; do
    if [ -e /run/ionis-apps-wspr-new-$t ]; then
        systemctl daemon-reload >/dev/null 2>&1 || :
        systemctl preset $t >/dev/null 2>&1 || :
        # preset enables for the next boot; a running host starts it now, if preset enabled it.
        if systemctl -q is-enabled $t 2>/dev/null; then systemctl start $t >/dev/null 2>&1 || :; fi
        rm -f /run/ionis-apps-wspr-new-$t
    fi
done

%preun wspr
%systemd_preun wspr-download.timer wspr-live-download.timer wspr-live-ingest.timer wsprdaemon-refresh.timer wsprdaemon-refresh.service

%postun wspr
%systemd_postun_with_restart wspr-download.timer wspr-live-download.timer wspr-live-ingest.timer wsprdaemon-refresh.timer

%files solar
%{_bindir}/solar-kp-download
%{_bindir}/solar-kp-ingest
%{_bindir}/solar-sfi-download
%{_bindir}/solar-sfi-ingest
%{_bindir}/solar-ssn-download
%{_bindir}/solar-ssn-ingest
%{_bindir}/solar-hp30-download
%{_bindir}/solar-hp30-ingest
%{_bindir}/solar-versions
%{_bindir}/goes-xrs-download
%{_bindir}/goes-xrs-ingest
%{_unitdir}/solar-kp-refresh.service
%{_unitdir}/solar-kp-refresh.timer
%{_unitdir}/solar-sfi-refresh.service
%{_unitdir}/solar-sfi-refresh.timer
%{_unitdir}/solar-ssn-refresh.service
%{_unitdir}/solar-ssn-refresh.timer
%{_unitdir}/solar-hp30-refresh.service
%{_unitdir}/solar-hp30-refresh.timer
%{_unitdir}/solar-versions.service
%{_unitdir}/solar-versions.timer
%{_unitdir}/goes-xrs-refresh.service
%{_unitdir}/goes-xrs-refresh.timer
%{_bindir}/solar-download
%{_bindir}/dscovr-archive-download
%{_bindir}/dscovr-archive-ingest
%{_unitdir}/dscovr-archive-refresh.service
%{_unitdir}/dscovr-archive-refresh.timer
%{_bindir}/dscovr-ingest
%{_bindir}/solar-live-update
%{_unitdir}/dscovr-ingest.service
%{_unitdir}/dscovr-ingest.timer
%{_unitdir}/solar-live-update.service
%{_unitdir}/solar-live-update.timer

# solar-backfill and solar-history-load wrote the retired solar.bronze and failed on every
# run after it was dropped. Their files leave with this package; stop and disable them
# first, while the unit files still exist, or the enable links are left dangling.
%pre solar
if [ $1 -gt 1 ]; then
    systemctl --no-reload disable --now solar-backfill.timer solar-history-load.timer solar-xray-refresh.timer >/dev/null 2>&1 || :
fi
# A first install: %%posttrans applies the presets (see %%posttrans wspr).
[ $1 -eq 1 ] && touch /run/ionis-apps-solar-fresh || :
# A timer an upgrade adds: see %%pre wspr.
if [ $1 -gt 1 ]; then
    for t in solar-hp30-refresh.timer solar-versions.timer; do
        [ -e %{_unitdir}/$t ] || touch /run/ionis-apps-solar-new-$t
    done
fi

%post solar
%systemd_post dscovr-ingest.timer dscovr-archive-refresh.timer solar-live-update.timer solar-kp-refresh.timer solar-sfi-refresh.timer solar-ssn-refresh.timer solar-hp30-refresh.timer solar-versions.timer goes-xrs-refresh.timer

# %%posttrans, not %%post: see %%posttrans wspr.
%posttrans solar
if [ -e /run/ionis-apps-solar-fresh ]; then
    systemctl daemon-reload >/dev/null 2>&1 || :
    systemctl preset dscovr-ingest.timer dscovr-archive-refresh.timer solar-live-update.timer solar-kp-refresh.timer solar-sfi-refresh.timer solar-ssn-refresh.timer solar-hp30-refresh.timer solar-versions.timer goes-xrs-refresh.timer >/dev/null 2>&1 || :
    rm -f /run/ionis-apps-solar-fresh
fi
for t in solar-hp30-refresh.timer solar-versions.timer; do
    if [ -e /run/ionis-apps-solar-new-$t ]; then
        systemctl daemon-reload >/dev/null 2>&1 || :
        systemctl preset $t >/dev/null 2>&1 || :
        # preset enables for the next boot; a running host starts it now, if preset enabled it.
        if systemctl -q is-enabled $t 2>/dev/null; then systemctl start $t >/dev/null 2>&1 || :; fi
        rm -f /run/ionis-apps-solar-new-$t
    fi
done

%preun solar
%systemd_preun dscovr-ingest.timer dscovr-archive-refresh.timer solar-live-update.timer solar-kp-refresh.timer solar-sfi-refresh.timer solar-ssn-refresh.timer solar-hp30-refresh.timer solar-versions.timer goes-xrs-refresh.timer

%postun solar
%systemd_postun_with_restart dscovr-ingest.timer dscovr-archive-refresh.timer solar-live-update.timer solar-kp-refresh.timer solar-sfi-refresh.timer solar-ssn-refresh.timer solar-hp30-refresh.timer solar-versions.timer goes-xrs-refresh.timer

%files contest
%{_bindir}/contest-download
%{_bindir}/contest-ingest
%{_unitdir}/contest-refresh.service
%{_unitdir}/contest-refresh.timer
%{_unitdir}/rbn-download.service
%{_unitdir}/rbn-download.timer
%{_unitdir}/rbn-ingest.service
%{_unitdir}/rbn-ingest.timer
%{_bindir}/rbn-download
%{_bindir}/rbn-ingest

%pre contest
# A first install: %%posttrans applies the presets (see %%posttrans wspr).
[ $1 -eq 1 ] && touch /run/ionis-apps-contest-fresh || :

%post contest
# contest-refresh.timer is left out: %%systemd_post presets on a first install, and a catch-all
# preset would enable it before the archive is ready (see %%posttrans contest).
%systemd_post rbn-download.timer rbn-ingest.timer

%posttrans contest
if [ -e /run/ionis-apps-contest-fresh ]; then
    systemctl daemon-reload >/dev/null 2>&1 || :
    systemctl preset rbn-download.timer rbn-ingest.timer >/dev/null 2>&1 || :
    rm -f /run/ionis-apps-contest-fresh
fi
# contest-refresh.timer is not preset: it is enabled by hand once the service account can write
# the contest-log tree and the first full fetch has run (see 90-ionis-apps.preset).

%preun contest
%systemd_preun rbn-download.timer rbn-ingest.timer contest-refresh.timer contest-refresh.service

%postun contest
%systemd_postun_with_restart rbn-download.timer rbn-ingest.timer contest-refresh.timer

%files pskr
%{_bindir}/pskr-capture
%{_bindir}/pskr-capture-ingest
%{_unitdir}/pskr-capture.service
%{_unitdir}/pskr-capture-ingest.service
%{_unitdir}/pskr-capture-ingest.timer

%pre pskr
# A first install: %%posttrans applies the presets (see %%posttrans wspr).
[ $1 -eq 1 ] && touch /run/ionis-apps-pskr-fresh || :

%post pskr
%systemd_post pskr-capture.service pskr-capture-ingest.timer
# Retired in 4.9.0. On an upgrade this runs while the previous package's unit files are
# still on disk (rpm removes them after this scriptlet), so the old collector and its
# ingest timer are stopped and disabled before their files disappear, never left running
# from a deleted unit.
if [ $1 -gt 1 ]; then
  systemctl disable --now pskr-collector.service pskr-ingest.timer >/dev/null 2>&1 || :
fi

%posttrans pskr
if [ -e /run/ionis-apps-pskr-fresh ]; then
    systemctl daemon-reload >/dev/null 2>&1 || :
    systemctl preset pskr-capture.service pskr-capture-ingest.timer >/dev/null 2>&1 || :
    rm -f /run/ionis-apps-pskr-fresh
fi

%preun pskr
%systemd_preun pskr-capture.service pskr-capture-ingest.timer

%postun pskr
%systemd_postun_with_restart pskr-capture.service pskr-capture-ingest.timer

%changelog
* Sat Jan 02 2027 KI7MT <ki7mt@yahoo.com> - 4.32.2-1
- Go libraries updated with security fixes (#117): compress 1.20.2, brotli 1.2.7, otel 1.47.0,
  x/net 0.65.0, x/crypto 0.61.0. Building needs Go 1.26 or later. No program changed
* Wed Dec 30 2026 KI7MT <ki7mt@yahoo.com> - 4.32.1-1
- wspr-live-ingest sends a day's rows in batches of 500,000 (#115). ClickHouse 26.12
  refuses a compressed block over 256 MiB, and a whole day went as one, so the 2026-12-30
  load failed. wspr.bronze still gets one insert, after the last batch
* Thu Dec 24 2026 KI7MT <ki7mt@yahoo.com> - 4.32.0-1
- lake-sync -opening: the lake's opening inventory (#111, IONIS-LAKE-0021). Lists every file
  in the spools with its size, SHA-256 and mtime; copies each fetch into raw/ as a revision,
  dated by the collector's record where there is one (rev=<time>, its precision recorded),
  else rev=opening-<date>-<sha256[:12]>; keeps our own irreplaceable history in state/; and
  writes inventory.parquet, inventory-summary.md and SHA256SUMS to manifests/opening-<date>/
  only when every copy was checked. Made once per lake; any listing problem copies nothing.
  -attach adds documents to the manifest; -exclude leaves an exact folder out, unread
- Receipts for dscovr-ingest, goes-xrs-download and dscovr-archive-download (#112): each fetch
  gets the lake's receipt once its bytes are in place; one that can't be written removes the
  file, so the next run fetches it again. dscovr-archive-download keeps a replaced file's
  earlier copy as <name>.<mtime>.<sha12>.kept. lake-sync finds their bytes
- solar-download and dscovr-ingest send an identifying User-Agent, which receipts record as
  the collector (#112)
* Thu Dec 24 2026 KI7MT <ki7mt@yahoo.com> - 4.31.0-1
- Fetch receipts (#108): wspr-live-download, wsprdaemon-download, wspr-download and every
  solar collector write a receipt for each fetch, once its bytes are in place, into
  <spool>/receipts/YYYY/MM/, written once and never replaced: source, partition, fetch time
  to the microsecond, origin, upstream headers, collector, status, and each file's bytes,
  rows and SHA-256 (IONIS Data Spec IONIS-LAKE-0010). Solar's history .meta.json gains
  received_at and collector, so a receipt a failed run left out is written again exactly
- wspr-download keeps the monthly archive a larger copy replaces, under
  history/<name>.<mtime>.<sha12>.kept; before, the earlier bytes were lost (#108)
- NEW lake-sync, with lake-sync.service and an hourly lake-sync.timer (#109): copies each
  receipted fetch into the lake's raw/<source>/<partition>/rev=<rev>/, reads the copy back
  past the page cache and checks its SHA-256 before publishing it, never replaces anything in
  the lake, and only reads the spools. Fails on any receipt it cannot copy, and on a receipt
  older than -max-age (24h) not yet in the lake. The timer ships DISABLED (not in the preset):
  fleet-ops lake.yml enables it once the lake is mounted. IONIS_LAKE_DIR in paths.conf; an
  upgraded host keeps its paths.conf (noreplace), and lake.yml adds the line
- solar-live-update.sh falls back to IONIS_SOLAR_DATA_DIR, so its fetches land in the spool
  the other solar collectors and lake-sync use (#109)

* Wed Dec 23 2026 KI7MT <ki7mt@yahoo.com> - 4.30.0-1
- POTA collection retired (#106): pota-spots and the ionis-apps-pota subpackage are gone,
  with their units, preset line and the IONIS_POTA_DATA_DIR setting. The meta package
  Obsoletes ionis-apps-pota, so this upgrade removes it; on 4.29.0 a dnf remove of it would
  have taken ionis-apps and every subpackage with it. pota.spots was exported to
  /mnt/pota-data/archive and dropped. An upgraded host keeps its paths.conf (noreplace):
  the IONIS_POTA_DATA_DIR line stays until fleet-ops ionis-raw-layer.yml removes it

* Sat Dec 19 2026 KI7MT <ki7mt@yahoo.com> - 4.29.0-1
- pskr-capture (#78:C14-02): when the feed has been silent for -silent (5 min) with the
  connection up, and the connection has been up as long, it writes a "restart" event, shuts
  down as usual (the hour's file closed and renamed) and exits 75; the unit's
  Restart=on-failure starts a fresh client and subscription. On 2026-12-17 the broker stopped
  delivering for 2 h 16 min with the connection up, and the capture only waited. While the
  connection is down, paho's own reconnect is left to run. A subscription the broker refuses
  is a "subscribe_failed" event

* Sat Dec 19 2026 KI7MT <ki7mt@yahoo.com> - 4.28.0-1
- wsprdaemon-download -refetch -consensus (#78:C3): counts each listed day on all three
  WsprDaemon servers and fetches the copy two of them agree on, from a server that agrees.
  A day whose copy is already the agreed one is left; a day no two servers agree on is kept
  and not fetched. A copy of another count is refused and the other agreeing server asked;
  one the loader could not tell from ours, or from the copy ours replaced, is refused. Rows
  the agreed copy lacks are recorded in its fetch record, not refused. -dry-run prints the
  plan per day and fetches nothing

* Fri Dec 18 2026 KI7MT <ki7mt@yahoo.com> - 4.27.0-1
- wsprdaemon-download -refetch DAY,... (with -tables; -dry-run lists them) fetches named days
  again (#78:C3): for days -verify finds the server holding more rows of. A new copy replaces
  the day only holding every row of the old (whole rows, all columns but ingested_at, by
  value); the old file and fetch record are kept in history/<table>/ with a .meta.json, and
  the new record names the copy it replaced
- wsprdaemon-ingest loads a day -refetch replaced in place of the old copy's rows, only when
  the file's own fetch record names the copy the load log holds and that copy is kept; any
  other change at a loaded path is refused, now including one of the same size

* Fri Dec 18 2026 KI7MT <ki7mt@yahoo.com> - 4.26.0-1
- wspr-live-download: a day file that cannot be read to its end (rows that are not spots, as
  when a server exception was written into it, or gzip data cut short) is damaged, not a
  reason to keep it (#78:C3). Every readable spot is still compared with the new answer;
  when it holds them all the day is replaced and the damaged copy kept in history/, its
  .meta.json naming the damage. The nightly count queues a damaged file for a re-fetch
  instead of skipping it. Heals 2026-12-10, cut at row 4,316,995

* Wed Dec 16 2026 KI7MT <ki7mt@yahoo.com> - 4.25.0-1
- pskr-capture writes a "silent" event after -silent (default 5 min) with no message and
  "resumed", naming the first message back, when they return (#78:A4). Covers a running
  capture only: while pskr-capture is not running nothing is written (missing hours)
- rbn-download, wspr-download, wspr-live-download, goes-xrs-download and
  dscovr-archive-download record each file's bytes, SHA-256, fetch time and URL in its
  folder's fetched.tsv, before it is renamed into place (#78:A3); the writer is shared
  with contest-download (internal/common)

* Wed Dec 16 2026 KI7MT <ki7mt@yahoo.com> - 4.24.0-1
- pskr-capture-ingest -standby <folder beside the capture root> (#78:C13): loads a standby
  capture's files, only messages whose sq the table lacks, under file_path ../<folder>/<path>;
  the rest counted in the load log's rejects (in_capture_already, standby_event, no_sq), so
  rows_read balances. A file loads once the main capture is loaded 30 minutes past it and no
  unloaded main file could overlap it; one at a time, in path order. A standby file cut short
  fails the run. pskr-capture-ingest.service runs the standby pass after the normal one, on
  ${IONIS_PSKR_DATA_DIR}/capture-standby ("nothing to load" when it is absent)
- pskr-capture-ingest: one load per table at a time (flock in /tmp); a capture root that is a
  link is resolved, no longer walked as empty
* Wed Dec 16 2026 KI7MT <ki7mt@yahoo.com> - 4.23.0-1
- contest-download fetches only what the CQ/ARRL public-log listings added (#78:C10): years from
  the sites' own links, the newest two published years' listings re-read each run (-refresh for
  the rest), one request per 3 s, no redirects, 429/Retry-After honoured and saved, a log never
  fetched twice or replaced. Each arrival recorded in <folder>/fetched.tsv with its SHA-256;
  -record-held records logs already held. One run at a time (flock beside the logs)
- contest-ingest -reconcile: listing vs disk vs load log per contest/year/mode, report only;
  one loader per table (flock in /tmp); an archive root holding _v2 and an empty -host refused
- contest-refresh.service/.timer (Sunday 05:00 UTC): download, load, reconcile, as ionis-ingest.
  Not enabled by install or preset: enable by hand once the archive is group-writable and the
  first full fetch has run
* Wed Dec 16 2026 KI7MT <ki7mt@yahoo.com> - 4.22.0-1
- dscovr-ingest -null-false-zeros (one-off, #78:C6): restores NULL in solar.dscovr where 4.3.2
  and earlier stored the feed's null as 0 (rows written before the 4.4.0 install, 2026-09-24
  05:24:57 UTC): each plasma 0, and Bt with its components where all four are 0. Report only
  without -apply. With -apply, the rows as they were are first written to
  <raw-dir>/history/false-zeros-<run>/ (Parquet + meta.json with SHA-256), read back and synced;
  the corrected rows are re-inserted with a later updated_at (no DELETE), and the counts checked.
  Run as ionis-ingest.
* Tue Dec 15 2026 KI7MT <ki7mt@yahoo.com> - 4.21.0-1
- wsprdaemon-download: asks the answering server for the day's count before each download (one
  more paced request); a file below the count is refused and the server rests, a file above it is
  kept. The fetch record holds both (server_rows, counted_at).
- wsprdaemon-download -verify: compares every fetched day with the servers' day counts, one
  request per table per month, grouped by UTC day; report only, changes nothing. Files without
  records, records without files and impossible dates are reported, not compared.
- wsprdaemon-refresh (new, daily 03:30 UTC): download (at most 30 days a run), then load, as
  ionis-ingest. Enabled by the preset. Install only after the reloaded WsprDaemon tables are in place.
- wspr-live-download: re-fetches grown days over 90 days (was 30), furthest behind first,
  -verify-max 7. A raw file is never overwritten: before a re-fetch replaces a day, the earlier
  copy is kept as history/YYYY/MM/DD.<mtime>.<sha256[:12]>.jsonl.gz.kept with a .meta.json
  (hard link, or a copy where a link is refused); if keeping fails, nothing is replaced.
  wspr-live-ingest skips history/.
- Packaging: timers an upgrade adds, and every subpackage's timers on a first install, are preset
  in %posttrans, after 90-ionis-apps.preset is on disk (4.20.0 left its new solar timers disabled).
  Removal also stops wsprdaemon-refresh.service.
* Tue Dec 15 2026 KI7MT <ki7mt@yahoo.com> - 4.20.0-1
- solar-versions (new, hourly at :50): solar as-of history. Reads the kept copies in history/ in
  fetch order and appends to solar.{kp,hp30,sfi,ssn,kp_noaa}_versions only what each changes,
  withdrawals included; one solar.ingest_log row per copy. The backfill is the same program.
  Refuses a copy older than one processed, and a whole-series copy that would withdraw more than
  10 keys; loads a partial NOAA window without withdrawals; one writer at a time. Requires
  ionis-core 4.14.0 (IONIS Data Spec 5.2.0).
- solar-hp30-download, solar-hp30-ingest (new, daily 02:40 UTC): GFZ Hp30/ap30 since 1985 into
  solar.hp30_bronze. The download must cover every half-hour from 1985-01-01 to a day's 23:30;
  a retry after a good fetch does not fetch again. CC BY 4.0.
- Downloads are stamped when the body arrives (fetched_at_kind receipt, milliseconds), not before
  the request. solar-download does not keep in history a body that is not the data.
- Solar parsers shared in internal/solarparse; the Kp, SFI and SSN ingesters' output is unchanged.
- Every downloader is HTTPS only, the first request and every redirect (common.HTTPSClient, #82).
- Upgrade presets and starts the two new timers; existing timers keep the operator's settings.
* Mon Dec 14 2026 KI7MT <ki7mt@yahoo.com> - 4.19.0-1
- wspr-live-ingest: writes the reloaded wspr.bronze (19 columns) by wspr-reload's own parser and
  converter: frequency in Hz, frequency_precision 'Hz', source 'wspr.live daily', signed code,
  whole version; copies of one id in a file kept by the reload's merge order. Refuses a target
  not in that shape, so it writes nothing until the swap (requires ionis-core 5.0.0). A file
  holding a wspr.live server error, a spot of another day or no valid spot is refused and not
  watermarked; -skip-files REL=BYTES passes over a copy kept for audit; any failed file exits 1.
- wspr-live-ingest: each file's load-log row records rows read and rejects by reason (an id
  already held, a second copy of an id), as the other ingesters do; refuses a load log without them.
- Retired: wspr-turbo (binary, service, timer; disabled on upgrade), wspr-shredder,
  wspr-parquet-native. wspr-reload and wspr-live-ingest are wspr.bronze's only writers.
- wspr-reload: -replace lifts ClickHouse's drop size limit only when a plain TRUNCATE hits it.
* Sun Dec 13 2026 KI7MT <ki7mt@yahoo.com> - 4.18.0-1
- wspr-live-download: a day the server stopped mid-answer is never saved. wspr.live stops a query
  at 15 s and, having already sent 200, writes its exception into the body; 4.17.0 saved such days
  as complete. Each day is now asked for in -chunk-hours pieces (default 6), each counted on the
  server first: a settled window must match its count exactly, one still filling may only have
  grown. Every line must be a JSON row timed inside its piece. A day is renamed into place only
  when every piece has passed. Retries never come sooner than -delay; a Retry-After is honoured,
  clamped to [1 min, 1 h], and kept on disk for the next run. One run per archive (lock).
- wspr-live-download.service: TimeoutStartSec 1 h -> 6 h, so a 1 h Retry-After is waited out.
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.17.0-1
- wsprdaemon-download (ionis-apps-wspr, new): WsprDaemon's spots and noise, one settled UTC day per
  file (8 days old), from its three public servers in rotation, at most one request every 15 s in
  total and never in parallel; Retry-After honoured. An answer is kept only whole, in WsprDaemon's
  layout (names, types, widths, nullability, whole-second times) and timed in the day asked for,
  with a fetch record; archived days are never replaced.
- wsprdaemon-ingest: one day of a table comes from one file (two files for a day, or a day another
  file already holds by name or by row time, are refused before insert); a file whose size differs
  from its load record is refused; nothing is narrowed on load: a table column that does not hold
  the files' type exactly stops the run, and azimuths are read as Float32. Requires ionis-core
  4.12.0 (Float32 azimuths).
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.16.0-1
- wsprdaemon-ingest: a null in a column that can't hold one refuses the file, where 4.15.0 loaded
  the column's default (band 0) and exited 0; one lock per table written, so two runs can't load the
  same table at once; a file the table holds any row for, at any time, is refused while the log has
  no record of it, and the whole file is loaded with no day filter; the log's columns are checked;
  redirects are refused. Parquet footers are read to a nesting depth of 64. URLs in errors have their
  query values and user info redacted.
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.15.0-1
- wsprdaemon-ingest (ionis-apps-wspr): loads WsprDaemon's daily Parquet files, spots and noise, as
  served, through ClickHouse's Parquet reader on this machine; each file's row count is read from its
  own footer and must equal what is loaded, or nothing is recorded; a file whose columns differ from
  WsprDaemon's layout is refused; --full loads only into empty tables; a file already in the table is
  refused (requires ionis-core 4.10.0). Replaces the unmerged wsprdaemon-backfill.sh.
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.14.0-1
- pskr-capture-ingest: a null for a field with a column no longer also goes to extra; a t/t_tx
  outside 1970..2106 is NULL with its value in extra, never wrapped; every file's load is recorded
  with reconciliation (rows_read, rejects); --full loads only into empty tables and fails on a
  missing, unreadable or empty capture folder; a file already in the table is refused (requires
  ionis-core 4.9.0).
- Solar downloads keep every fetch under <solar dir>/history/YYYY/MM/DD/, with the server's
  Last-Modified (the publication time), fetch time, URL and SHA-256; identical fetches are not kept
  again, and the fetch is kept before the live copy is replaced.
- internal/chparam: shared ClickHouse parameter escaping and table checks.
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.13.0-1
- contest-ingest names every change it makes in patches (ASCII-only upper-casing keeps bytes that
  aren't valid UTF-8 as sent), refuses a frequency UInt32 kHz can't hold, records every file with
  reconciliation (rows_read, rejects), and writes contest.log_metadata in the same pass: one row per
  log, claimed score signed or NULL (requires ionis-core 4.8.0).
- --full loads only into empty tables; --prime removed; -log-table and -meta-table for a reload.
- An incremental run refuses a file already in bronze without a load record; the file name is
  escaped for both of the server's readings of a query parameter.
* Fri Dec 11 2026 KI7MT <ki7mt@yahoo.com> - 4.12.0-1
- rbn-ingest rewritten for IONIS Data Spec 2.0.0's rbn.bronze (frequency in Hz, speed Int16): the
  tenth of a kHz is kept, negative speeds are kept as sent, and band comes from the exact frequency.
  Each file is counted first and refused if the table already holds its time range without a log
  record; rows are inserted in bounded blocks; every row read is loaded or rejected for a counted
  reason, recorded in the load log (rows_read, rejects). It refuses the old table layout: an
  existing table moves by a reload (requires ionis-core 4.7.0).
- One WSPR row converter for the archive and wspr.live: Hz, signed code, full version, the archive's
  backslash escape and exponent frequencies.
- wspr-download never replaces an archive file with a smaller copy.

* Thu Dec 10 2026 KI7MT <ki7mt@yahoo.com> - 4.11.0-1
- Raw layer (data pipeline package A): every polled feed keeps its responses as received, before
  anything is inserted. pota-spots keeps them in $IONIS_POTA_DATA_DIR/spots (a new paths.conf entry),
  dscovr-ingest in $IONIS_SOLAR_DATA_DIR/dscovr-rtsw, and solar-live-update keeps the inputs of each
  live_conditions row in live-history/. If the raw copy can't be written, nothing is inserted.
- Remove wspr-backfill, which fetched and inserted in one step with no file kept; wspr-live-download
  and wspr-live-ingest do the same work and keep the files.
- New installs: set IONIS_POTA_DATA_DIR; an upgrade keeps the existing paths.conf (noreplace).

* Wed Dec 02 2026 KI7MT <ki7mt@yahoo.com> - 4.10.0-1
- Add pota-spots and the ionis-apps-pota package: polls the Parks on the Air activator
  spot feed every two minutes into ClickHouse pota.spots (schema: ionis-core
  34-pota_spots.sql), to count where activators operate by band and mode. POTA states
  no request limit; a Retry-After is clamped to between a minute and an hour and kept
  in IONIS_STATE_DIR, a new paths.conf setting, so no run calls POTA until it passes.
* Sat Sep 26 2026 KI7MT <ki7mt@yahoo.com> - 4.9.0-1
- Retire pskr-collector and pskr-ingest: binaries, units, presets and build targets
  removed. The collector's grid regex erased valid grids on 6.75 B rows over seven
  months; pskr-capture replaced it (4.7.0). Both were stopped and disabled on
  2026-09-26 at 15:25 UTC after exact parity on four windows; the last spots file was
  loaded and pskr.bronze is frozen at 7,246,715,981 rows (#37). An upgrade stops and
  disables both before their unit files are removed. Source stays in git history.
* Sat Sep 26 2026 KI7MT <ki7mt@yahoo.com> - 4.8.0-1
- pskr-capture-ingest: pskr-capture's files into pskr.capture_bronze, one row per line
  (message or event); every payload field its own column, any unknown field or
  unexpected type kept in extra; a crashed hour (.partial untouched for 2 h) loaded up
  to its cut, the cut line kept with parse_error; watermark pskr.capture_ingest_log.
  Hourly timer. Requires ionis-core >= 4.5.0 (#37).
- internal/watermark: LoadWatermarkTable / InsertLogEntriesTable for a watermark
  table not named <db>.ingest_log.
* Sat Sep 26 2026 KI7MT <ki7mt@yahoo.com> - 4.7.0-1
- pskr-capture: records the PSK Reporter MQTT feed exactly as it arrives -- payload
  bytes, receive time and topic per message; connect/loss/drop events in the file; no
  filtering; TLS to :1884; hourly files written as .partial and renamed on clean close.
  pskr-collector filtered non-HF spots, erased 8/10-character grids (28% of grid
  values), kept 8 of 13 fields and turned a missing timestamp into 1970 (#37).
- pskr-ingest: load spots-*.jsonl.gz only, so capture files are never read by it.
* Fri Sep 25 2026 KI7MT <ki7mt@yahoo.com> - 4.6.0-1
- solar-kp-ingest, solar-ssn-ingest: every data line a row with every source column,
  line number and raw text; -1 is NULL (Kp used to SKIP -1 lines); an unreadable line
  is kept with parse_error. Loaded through internal/stagedload (staging, count checked
  against the file, EXCHANGE TABLES); the success line reports the table's count.
  Requires ionis-core >= 4.4.0 (new kp_bronze / ssn_bronze schemas).
- internal/stagedload: the staged-replace pattern from #46 as a shared package.
* Fri Sep 25 2026 KI7MT <ki7mt@yahoo.com> - 4.5.2-1
- solar-sfi-ingest: every data line of Penticton's file is a row -- the 49 observations
  that share a rounded fluxtime are no longer collapsed, and fluxjulian is stored. Loads
  into a staging table, checks the staged count equals the file's data lines, then
  EXCHANGE TABLES; reports the count read back from the table, not what was sent.
  Requires ionis-core >= 4.3.1 (new sfi_bronze schema). Fixes #46.
* Fri Sep 25 2026 KI7MT <ki7mt@yahoo.com> - 4.5.1-1
- dscovr-archive-download: create every directory level (mirror root, product, year,
  month) group-writable with setgid. Only month and year were, so dscovr/f1m and
  dscovr/m1m came out 0755 and a new year would have failed (#35).
- solar-download: stop fetching goes_xray_7day.json; nothing reads it since the
  GOES X-ray archive replaced the 7-day window (#36).
* Fri Sep 25 2026 KI7MT <ki7mt@yahoo.com> - 4.5.0-1
- goes-xrs-download / goes-xrs-ingest: GOES X-ray from NOAA NCEI's 1-minute science
  archive (xrsf-l2-avg1m_science), GOES-16/17/18/19 from 2017-02-07: one source, one
  download, one ingest, into solar.goes_xrs_1m_bronze. Files are netCDF-4, read with
  Unidata's ncdump; nothing is linked. Requires: netcdf (EPEL). Refs #36.
- Retire solar-xray-download / solar-xray-ingest and solar-xray-refresh: they polled
  SWPC's 7-day window, so solar.xray_bronze never held more than a week. %pre disables
  the old timer on upgrade.
* Thu Sep 24 2026 KI7MT <ki7mt@yahoo.com> - 4.4.0-1
- dscovr-archive-download: mirror NOAA NCEI's DSCOVR archive (plasma f1m, magnetometer
  m1m; one gzipped netCDF-3 file per day from 2016-07-26) unchanged, via the S3 listing
  behind archive.data.noaa.gov. Incremental; fails if the mirror is incomplete (#35).
- dscovr-archive-ingest: every record of every file into solar.dscovr_{f1m,m1m}_bronze;
  missing_value -> NULL, flags as sent, a new non-flag variable refuses the file.
  Watermarked in solar.ingest_log; batch spans files. Requires ionis-core >= 4.2.0.
- internal/netcdf3: pure-Go netCDF classic reader, checked against scipy on real files.
- dscovr-ingest: the live feed's null is stored as NULL, not 0 (7,049 speed and 6,433
  density zeros had accumulated). Requires the ionis-core 4.2.0 Nullable columns.
- dscovr-archive-refresh.timer (daily), enabled by the preset.
* Wed Sep 23 2026 KI7MT <ki7mt@yahoo.com> - 4.3.2-1
- solar-xray-download: a failed dated copy now fails the run. It was a WARN with exit 0,
  so the unit succeeded while the only X-ray history stopped growing; xray-archive/ had
  been created 0755 by a hand run and the service user could not write it (#34). The
  archive directory is created 2775 (group-writable, setgid) and the dated file is
  written beside its name and renamed, so a same-day copy by another account is replaced.
* Wed Sep 23 2026 KI7MT <ki7mt@yahoo.com> - 4.3.1-1
- solar: the per-source refresh timers (kp, sfi, ssn, xray) shipped in 4.1.x but were
  never enabled -- no preset was shipped, so %%systemd_post left them at the
  distribution default, disabled -- and kp/sfi bronze went stale from 2026-09-21.
  Ship 90-ionis-apps.preset, and name the refresh timers in the solar scriptlets.
- solar: retire solar-backfill, solar-history-load, solar-refresh and the old
  solar-ingest. All four wrote the retired solar.bronze; the two timers failed on
  every run after it was dropped, and solar-history-load kept recreating
  solar._tmp_history_load. %%pre disables the old timers on upgrade (#34).
* Wed Sep 23 2026 KI7MT <ki7mt@yahoo.com> - 4.3.0-1
- contest-ingest: bronze gets every QSO: line, good, bad or otherwise (Judge: ingest
  is packaging). Each row carries file_path, line_no, declared_year, the raw line,
  the named patches applied to read it, and parse_error when it could not be read.
  Off-year QSOs are tagged, not quarantined. Requires ionis-core >= 4.1.0.
- contest-ingest: --quarantine-table, --reject-table and --no-quarantine removed.
- contest-ingest: the batch spans files, one per worker, so -batch finally applies.
  A full reload went from ~90 minutes to under a minute (#22).
- contest-ingest: a file is watermarked only after its rows are in bronze. A failed
  bronze insert used to be logged and the file watermarked anyway, losing its rows.
- contest-ingest: Cabrillo band designators (2.3G) and a mode glued to the frequency
  (21170CW) are read, not rejected.
* Wed Sep 23 2026 KI7MT <ki7mt@yahoo.com> - 4.2.5-1
- contest-ingest: the logging station is no longer held to callsignRe. That regex
  demands a trailing letter and real callsigns do not always have one -- LM1814,
  SZ3PC20, 7Q1 -- and since every QSO line in a file carries the same station, a
  failing callsign rejected the WHOLE FILE. A regression from 4.2.4, which made the
  worked-station side lenient and the logging-station side strict in one change.
  callsignRe is a LOCATOR for finding the worked station among variable-width
  exchange fields; it is not a validator, and it had twice been used as one.

* Wed Sep 23 2026 KI7MT <ki7mt@yahoo.com> - 4.2.4-1
- contest-ingest: a boundary marker before any QSO no longer ends a log. 893 files
  in the mirror -- 889 of them from 2020 -- put END-OF-LOG after the header block
  and before the first QSO line. Closing the section there reset the headers, so
  every QSO after it had no callsign and the whole file was lost. Written by N1MM,
  N3FJP, CTESTWIN and QARTest among others, so a publisher-side artifact of the
  2020 archives rather than a logger bug.
- contest-ingest: the QSO: tag is split off wherever it sits. Logs that write no
  space after the colon (QSO:14080) yielded one token, so the frequency stayed glued
  to the tag and every such line failed as a bad frequency -- 266 of the 577 lines in
  cq-wpx-rtty/2020/ur8eq.log, a file that mixes both spellings.
- contest-ingest: a missing CALLSIGN: header no longer rejects a QSO. Cabrillo puts the
  sent callsign in the QSO line itself, and myCall was passed to parseQSOLine and never
  read -- so the header could only ever reject a QSO, never rescue one. 253 files in the
  mirror have no CALLSIGN header at all and 107,793 of their 107,794 QSO lines name
  their station in the line. The header is now the fallback for the reverse case, a
  line whose own callsign field is junk.
- contest-ingest: parse rejects are now written even when a file fails entirely.
  The error paths returned before the reject write, so the files most worth
  diagnosing recorded nothing -- 'all 106 QSO lines failed to parse' and not one
  word about why.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.2.3-1
- contest-ingest: a skipped QSO line is now RECORDED, not just counted. parseFile
  returns []ParseReject (line number, category, full parser error, raw line) and
  the ingester writes them to contest.parse_rejects, capped at 100 lines per file.
- contest-ingest: the true per-file skip count goes to contest.ingest_log.
  skipped_rows via watermark.InsertLogEntryWithSkipped, never capped.
- New --reject-table flag (default contest.parse_rejects, empty disables).
- Rejects are written AFTER the data insert: a diagnostic must never be the reason
  a good file fails to land.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.2.2-1
- contest-ingest: parseFile walked only the FIRST log in a file. Publishers ship
  bundled logs (116 files in the mirror hold 295 logs between them), so 179 logs
  and 201,463 QSOs were in the archive and not in bronze. The file parsed, reported
  no error, and contributed its first station only.
- Sections are now walked, bounded by START-OF-LOG and END-OF-LOG independently;
  headers reset per section so each log's QSOs carry the station that logged them.
- Two callers the same defect hid: the CONTEST: label mismatch check judged only
  the first log, and grid enrichment enriched only the first station.
- contest-ingest: isCallsign kept everything before the first "/", which is right for
  KI7MT/KP4 and DL2AW/P but wrong for LX/ON9TT -- the call is after the slash in the
  prefix form. Those QSOs were SKIPPED, not mis-parsed. 1,607,413 prefix-form worked
  calls in the mirror. baseCall now picks the callsign-shaped component whichever side
  it is on, and handles PA/DL2AW/P where it is in the middle.
- contest-ingest: callsign suffix widened from 3 to 6 characters. Special-event calls
  (SN0MARCONI, HG24TISZA, OH100SRAL) were rejected and their QSOs skipped. Verified to
  introduce no false their_call matches across 7,209,211 QSO lines.
- contest-ingest: a QSO is no longer dropped because a callsign fails the shape test.
  7Q1 is a real licensed Malawi call and ends in a digit, which the regex forbids;
  2,461 QSOs in one contest-year alone. The regex cannot allow a trailing digit (599
  and 37 would match), so it keeps its job of LOCATING the field and loses its power
  to veto the row.
- contest-ingest: the positional fallback is per contest, from the Cabrillo template.
  Sweepstakes carries a four-part exchange so its received callsign is at f[9], not
  the generic f[7] -- a single hardcoded index would have written the SECTION into
  call_2 for every SS QSO. Indices verified against the mirror, 3,000 lines per
  contest, 100% agreement on one index each.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.2.1-1
- Makefile: add the eight solar-{kp,sfi,ssn,xray}-{download,ingest} commands to
  SOLAR_CMDS. They were added to cmd/ and to %files in 4.2.0 but never to the
  build list, so %files failed with eight "File not found" errors.
- Makefile: new check-spec target, run as a prerequisite of all, asserting every
  %{_bindir} entry in the spec is built by ALL_CMDS or installed from
  SOLAR_SCRIPTS. Fails at build time with a named list instead of at %files.
- VERSION file was 3.3.0 while the spec was at 4.2.0. The spec passes
  VERSION=%{version} explicitly so packaged binaries were stamped correctly, but a
  plain `make` stamped them 3.3.0. Now 4.2.1, matching the spec.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.2.0-1
- Solar ingest rebuilt: one downloader and one ingester per source, one table per
  source. The old path merged three NOAA streams into a row per (date,time) with
  max() over whatever had staged, so a stream that failed to download became 0 and
  the INSERT still succeeded. kp_index was a non-nullable Float32, making a missing
  Kp and a genuinely quiet Kp=0 the same value. April-August 2026 carry SFI on every
  row and Kp on none; every run reported success.
- MINOR: solar.bronze is superseded by solar.{kp,sfi,ssn,xray}_bronze. The old table
  is retained as solar.bronze_pre_rebuild_20260922. Consumers must be repointed.
- solar-kp-* : GFZ kp.gfz.de, the DEFINITIVE series 1932-present, re-fetchable in
  full. NOAA's Kp feed is a 7-day window and was our only source, which is why a
  missed day was unrecoverable. 276,784 rows, zero incomplete months in 94 years.
- solar-sfi-*: Penticton/NRC fluxtable.txt, 2004-10-28 to date, 3 observations a day
  with observed and adjusted flux, against NOAA's 30-day daily rollup.
- solar-ssn-*: SIDC/SILSO daily sunspot number, 1818-present. Source -1 means NO
  OBSERVATION and is stored NULL, not -1.
- solar-xray-*: NOAA GOES, aggregated to 3-hour buckets aligned to the Kp grid --
  max, mean and sample_count. Max because a flare is defined by its peak and a
  three-hour mean erases it. Raw files kept dated under xray-archive/ since this
  endpoint has only a 7-day window and no deep archive.
- internal/common/archive.go asserts on CONTENT, not HTTP status. Every solar
  endpoint failure this year returned 200: NOAA changed the Kp payload shape, GFZ
  moved host and served a 301 page, the DSCOVR products prefix was retired.
- Two date-range traps found and fixed by loading, not by review: ClickHouse
  DateTime spans 1970-2106 and silently wrapped GFZ's 1932-1969 into 2068-2106;
  Date spans 1970-2149 and wrapped SIDC's 1818-1969, losing 10,674 rows with no
  error. Now DateTime64 and Date32.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.1.1-1
- contest-ingest takes the contest label from the source DIRECTORY, not the
  CONTEST: header. The header is operator-typed free text and produced 41 labels
  for 15 contests across 37,495 rows -- CQ- WW- CW, CQWW SSB, CQ-WW-CW 2005, and
  one log whose SOAPBOX prose wrapped onto a line beginning CONTEST: and landed
  "TIMES BECAUSE UNABLE TO CATCH ANY SIGNAL. SORRY FOR THE MANY REPEAT" in the
  dimension. A GROUP BY contest over that is a word cloud, not a report.
- contest-download mirrors each publisher's site into <series>/<season>, so
  "cq-ww/2015cw" states the contest and mode as a fact about where the file came
  from. sourceDeclaredYear already trusts it for the date guard.
- An unknown series is REJECTED by name rather than guessed. Guessing is how the
  dimension got 41 labels.
- A CONTEST: header disagreeing with the directory is logged, not fatal: usually
  operator free text, occasionally a genuinely misfiled log upstream, which is a
  finding about the mirror rather than a reason to drop good QSOs.
- 15 series directories, 18 canonical labels (four series split cw/ph into
  separate seasons). Verified against the live mirror: all 201 season directories
  resolve.
- SHOULD HAVE BEEN IN 4.1.0. Written and tested before the site-paths work, then
  left uncommitted in a worktree while that ran. 4.1.0 was tagged and built
  without it.

* Tue Sep 22 2026 KI7MT <ki7mt@yahoo.com> - 4.1.0-1
- MINOR, not patch: the tools no longer carry site paths, so an upgrade changes
  how every one of them is configured. A host without /etc/ionis-apps/paths.conf has
  tools that refuse to run rather than tools that write somewhere arbitrary --
  the intended behaviour, but not a patch-level change.
- No compiled-in site paths in any binary. Resolution is flag, then
  /etc/ionis-apps/paths.conf, then a failure naming both. These ship on COPR, and a
  default like /mnt/ai-stack/solar-data/raw is a statement about one machine
  asserted to every machine that installs the package -- and it fails silently,
  because the tool creates the directory it was told to write to and then works
  perfectly. 19 flags across 15 binaries (IONIS-AI/ionis-apps#17, #18)
- NEW: /etc/ionis-apps/paths.conf, %config(noreplace). Site configuration, carrying
  this lab's values as a worked example. It lands in %{_sysconfdir}/%{name},
  which this package has shipped as an EMPTY directory since before this change
  -- the first draft invented /etc/ionis alongside it, which would have left the
  package owning two config directories, one of them still empty
- Shipped units read it through EnvironmentFile. Six of them hardcoded this
  lab's ClickHouse address and disagreed about which -- 192.168.1.90 in four,
  10.60.1.1 in wspr-live-ingest. One value, one place
- contest-ingest's --src defaulted to /mnt/contest-logs, the STALE tree rather
  than _v2: a corpus missing every season since 2016, in a shipped default
- Solar raw data moves off /mnt/ai-stack (AI stack ops only, Judge) to
  /mnt/solar-data; wspr run reports to /var/log/ionis. Migration is
  fleet-ops ionis-storage-separation.yml, which refuses to run until this
  package is installed
- Regression test internal/common/nositepaths_test.go scans cmd/ by VALUE, not
  by flag name -- the first sweep enumerated by name and missed five tools using
  -src and -outdir

* Sat Sep 19 2026 KI7MT <ki7mt@yahoo.com> - 4.0.9-1
- sysusers comment no longer carries the uid justification retracted in
  KI7MT/fleet-ops#191: the correction had landed in the playbook but not in
  the file that ships. Records the rule that survives instead — pin only when
  something outside your control already fixed the number (Watson)
- Create /var/lib/ionis-ingest via tmpfiles; sysusers names a home but does
  not make one, which only bites when something writes to $HOME
- %%post warns when a hand-placed /etc/systemd/system file shadows a unit this
  package installs. It never deletes: /etc is not ours. dnf succeeds and the
  timers stay green while the host runs the OLD unit, so silence is the
  dangerous default here. The list is DERIVED at build time from systemd/:
  the first version was hand-written and had already drifted before shipping,
  covering 14 of 23 units — nine timers uncovered (Watson)
- Note in sysusers that ionis-report is absent on purpose (it belongs to
  morning-health-check, which lives in fleet-ops)

* Sat Sep 19 2026 KI7MT <ki7mt@yahoo.com> - 4.0.8-1
- Package wspr-download and solar-backfill units, the two missed when the other
  nine moved into this package in 4.0.5 (KI7MT/fleet-ops#183)
- All 12 units now run as ionis-ingest:ionis-data, not as the interactive ki7mt
  account. A service account cannot log in; a human account can, and a rebuilt
  host has no ki7mt until someone creates it
- Create ionis-data/ionis-ingest via systemd-sysusers at install, with ids
  allocated automatically as sysusers.d(5) recommends — a public package should
  not claim fixed ids on someone else's system. This lab pins 970/971 in
  fleet-ops, which runs first; sysusers leaves existing accounts alone
- Fixes units being unusable outside this lab: before 4.0.8 they named `ki7mt`,
  an account no other host has, so every timer failed to start there
- REQUIRES fleet-ops ionis-service-accounts.yml to have run first on an existing
  host: it puts the data directories in the ionis-data group, without which the
  upgraded units start cleanly and cannot write

* Wed Sep 09 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.7-1
- solar-live-update: wspr.live_conditions was ENGINE = Memory, dropped and recreated on
  every run. Memory is lost on every ClickHouse restart, and it does not come back stale --
  it comes back EMPTY. ionis-hamstats reads solar_row.get("solar_flux", 100) and
  .get("kp_index", 3), so for up to 15 minutes after each restart the IONIS model ran on an
  invented SFI 100 / Kp 3 and the public site published those band predictions as current
  conditions. Same fabricated-number pattern as the SFI_FALLBACK=145 removed in 4.0.6.
- solar-live-update: converts the table to a durable append-only MergeTree, once and
  idempotently. CREATE TABLE IF NOT EXISTS cannot change an engine, so the script probes
  system.tables and converts only when it finds something other than MergeTree; this
  self-applies across the fleet with no migration step, and a host still holding the old
  Memory table would otherwise fail its INSERT every 15 minutes.
- solar-live-update: appends one row per run instead of replacing a single row, giving a
  15-minute record of live conditions rather than a volatile snapshot (~35k rows/year,
  TTL 2 years). Readers must ORDER BY updated_at DESC LIMIT 1; ionis-hamstats and
  ionis-docs are updated to match.
- Schema is authoritative in ionis-core 25-live_conditions.sql (also updated); the copy in
  the script exists only so a host whose DDL has not been re-applied can self-heal.
- tests/solar-live-update.test.sh: 30 checks, up from 20.
* Wed Sep 09 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.6-1
- solar-live-update: live SFI and Kp were fabricated, not measured. NOAA SWPC moved the
  10cm-flux and planetary-K endpoints to array-of-objects (~Apr 2026); both parsers still
  expected the retired shapes, and jq ERRORS on them rather than returning null, so `// 0`
  never fired and 2>/dev/null ate the evidence. SFI fell through to a hardcoded 145 and Kp
  to 0 -- a legal Kp, so it read as "quiet" rather than as a failure -- and the unit printed
  "updated successfully" and exited 0 every 15 minutes. solar-history-load was fixed for
  this same migration, which is why solar.bronze stayed correct while the live table did not.
- solar-live-update: removed the SFI_FALLBACK=145 constant. Missing or unparseable input now
  fails the run and leaves the previous row alone rather than overwriting real data with a
  plausible-looking guess.
- solar-live-update: ap_index was never parsed at all and was written as a hardcoded 0;
  a_running is in the same Kp record. Added Kp 0-9 and SFI 60-400 sfu range checks.
- wspr.live_conditions carried no timestamp of any kind, so a consumer reading 145 had no
  way to ask how old it was. Adds sfi_observed_at / kp_observed_at (NOAA's own time_tags)
  and updated_at. The table is DROP+CREATEd, since the three-column version is still
  resident wherever ClickHouse has not restarted.
* Wed Sep 09 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.5-1
- contest-download: discover published years per site; the hardcoded YearMax and the
  hand-kept ARRL instance-ID map are gone. 156 published year-sets discovered against
  122 held -- roughly 115M QSOs that were unreachable by configuration.
- contest-download: fix ARRL log-link parsing. The site moved from showpubliclog.php?q=HASH
  to ?cn=&yr=&call=; the old pattern matched zero links across all 72 ARRL year indexes
  and reported "Downloaded: 0, Failed: 0" -- success while fetching nothing.
- contest-download: a 200 parsing to zero links, a parse below the count the index
  advertises, and a discovery failure are errors now, not silent successes.
- contest-ingest: hold QSOs dated outside their source directory's year in
  contest.quarantine. Requires ionis-core 37-contest_quarantine.sql.
- contest-ingest: write quarantine before bronze, so a file whose quarantine insert
  fails has written no rows and stays unwatermarked for retry.
- Package the remaining 8 systemd units. 15 of 19 were hand-copied into
  /etc/systemd/system and owned by no package; upgrades never touched them.
* Sat Sep 05 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.4-1
- dscovr-ingest: migrate to NOAA RTSW endpoints (json/rtsw/rtsw_{mag,wind}_1m.json)
- NOAA retired /products/solar-wind/ entirely; ingest had failed since 2026-06-30
- Filter on the `active` spacecraft flag (feed now carries SOLAR1/ACE/IMAP concurrently)
- Record originating spacecraft per-row in source_file
- Fetch window is now ~24h, not 7d — outages beyond 24h need OMNIWeb backfill

* Sun May 17 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.3-1
- solar-history-load: extend the v4.0.2 NOAA Kp schema fix to the SFI
  30-day endpoint, which underwent the same array-of-objects migration
  but was missed in v4.0.2. Replaces .[1:][]/.[0]/.[1] positional indexing
  with .time_tag/.flux field access. Also drops the leftover "length - 1"
  header-row counts for both Kp and SFI display lines.
- Discovered by the morning-health-check PCS plugin pilot on its first
  run — see KI7MT/fleet-ops/plugins/morning-health-check.

* Tue Apr 28 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.2-1
- rbn-download: separate upstream archive gaps (HTTP 404) from real failures;
  the 11 known historical RBN gap days no longer trip the systemd timer with
  a nonzero exit code. Gap dates are summarized at the end of the run.
- solar-history-load: adapt to new NOAA SWPC Kp JSON schema (array-of-objects
  with time_tag/Kp/a_running fields) — replaces the old positional indexing
  that broke the 7-day Kp refresh and produced partial solar.bronze rows.

* Wed Feb 25 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.1-1
- Update README: dataset volumes to 14.34B rows, PSKR to 26M/day

* Wed Feb 25 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.0-2
- Remove Debian packaging (Launchpad cannot build the full stack)

* Wed Feb 25 2026 Greg Beam <ki7mt@yahoo.com> - 4.0.0-1
- Align version across all IONIS packages at 4.0.0 (Phase 4.0 release)

* Sat Feb 21 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.7-1
- Add dscovr-ingest: DSCOVR L1 solar wind ingester (Bz, Bt, speed, density, temp)
- Downloads 7-day rolling magnetometer + plasma JSON from NOAA SWPC
- Inserts into solar.dscovr via ch-go native protocol with LZ4 compression

* Thu Feb 19 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.6-1
- Add watermark tracking to rbn-ingest, wspr-turbo, and contest-ingest
- Add internal/watermark shared package (LoadWatermark, InsertLogEntry, PrimeFiles)
- All 3 ingesters now support --full, --prime, and --dry-run flags
- wspr-turbo detects cumulative file growth via file_size comparison
- Paired download+ingest pattern: every downloader has a partner ingester

* Tue Feb 17 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.4-1
- Add Debian packaging for Launchpad PPA (debian/ directory)
- Fix Launchpad build: set GOPATH/GOCACHE to writable dirs
- Fix Launchpad build: set GOTOOLCHAIN=local
- Fix day-of-week in debian/changelog

* Tue Feb 17 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.3-1
- Add ionis-validate to related repositories in README

* Fri Feb 13 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.2-1
- Fix solar-history-load: temp-table merge prevents ReplacingMergeTree stream loss
- Three NOAA streams (X-ray, Kp, SFI) now merged via GROUP BY before bronze insert

* Fri Feb 13 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.1-1
- Add Obsoletes/Provides to wspr, solar, contest subpackages for seamless upgrade
- Add pskr subpackage to main package Requires (was missing from install)

* Fri Feb 13 2026 Greg Beam <ki7mt@yahoo.com> - 3.0.0-1
- Rename package: ki7mt-ai-lab-apps → ionis-apps
- Move to IONIS-AI GitHub org
- Update Go module path: github.com/IONIS-AI/ionis-apps
- Require ionis-core >= 3.0.0
- Add Obsoletes/Provides for seamless RPM upgrade

* Wed Feb 11 2026 Greg Beam <ki7mt@yahoo.com> - 2.4.0-1
- V20 production release
- Add pskr-ingest: incremental JSONL→ClickHouse loader with watermark tracking
- Add pskr-ingest to pskr subpackage
- Fix hardware ref: Ryzen 9 9950X3D → Threadripper 9975WX

* Tue Feb 10 2026 Greg Beam <ki7mt@yahoo.com> - 2.3.2-1
- Version sweep: sync all hardcoded versions across scripts and sources
- Fix solar-live-update: auto-create Memory table after ClickHouse restart
- Add pskr subpackage for pskr-collector binary

* Sun Feb 08 2026 Greg Beam <ki7mt@yahoo.com> - 2.3.1-1
- Medallion architecture: all defaults target 'bronze' table
- Update benchmarks: wspr-turbo 22.55 Mrps with 16 workers (production config)
- Update README: convert tables to code blocks for COPR, add solar-backfill

* Sat Feb 07 2026 Greg Beam <ki7mt@yahoo.com> - 2.3.0-1
- Add contest subpackage: contest-download, contest-ingest, rbn-download, rbn-ingest
- contest-ingest: Cabrillo V2/V3 parser, 225.7M QSOs from 475K files across 15 contests
- rbn-ingest: RBN ZIP→CSV→ClickHouse, 2.18B rows in 3m32s (10.32 Mrps)
- Align version across all lab packages at 2.3.0

* Wed Feb 04 2026 Greg Beam <ki7mt@yahoo.com> - 2.2.0-1
- Add solar-backfill: GFZ Potsdam historical SSN/SFI/Kp backfill (1932-present)
- Add solar-backfill to RPM solar subpackage
- Phase 4.1 SSN Signal Recovery: backfill 25+ years of solar indices

* Tue Feb 03 2026 Greg Beam <ki7mt@yahoo.com> - 2.1.0-1
- Normalize band from frequency in all 5 CSV ingesters via bands.GetBand()
- Add internal/bands package: ADIF-MCP v3.1.6 full-spectrum band lookup
- Remove legacy Python ingester (source of band column contamination)
- Update benchmarks: wspr-turbo 24.67 Mrps, wspr-shredder 21.81 Mrps (9975WX)
- Align version across all lab packages at 2.1.0

* Tue Feb 03 2026 Greg Beam <ki7mt@yahoo.com> - 2.0.8-1
- Fix Silent Sun: solar-download now fetches NOAA SFI summary endpoint
- Add 3 new NOAA data sources (SFI live, SFI 30-day, X-ray 7-day)
- Add solar-live-update.sh for Now-Casting (15-min cron)
- Add solar-history-load.sh for training data (6-hour cron)
- Fix solar-live-update to parse correct SFI file with Cycle 25 fallback
- solar-download expanded from 7 to 10 data sources

* Mon Jan 20 2025 Greg Beam <ki7mt@yahoo.com> - 2.0.3-1
- Sync version across all lab packages
- Fix maintainer email in changelog

* Sat Jan 18 2025 Greg Beam <ki7mt@yahoo.com> - 2.0.0-1
- Major release with high-performance ingestion tools
- Add wspr-shredder: 14.4 Mrps uncompressed CSV ingester
- Add wspr-turbo: 8.8 Mrps streaming .gz ingester with klauspost/gzip
- Add wspr-parquet-native: 8.4 Mrps Parquet ingester
- All tools use ch-go native protocol with LZ4 compression
- Remove CUDA/GPU dependencies (CPU-only, static binaries)
- Update to Go 1.24

* Fri Jan 17 2025 Greg Beam <ki7mt@yahoo.com> - 1.0.0-1
- Initial package release
- Add wspr-ingest: CSV ingestion with dual-path (GPU/CPU)
- Add wspr-download: Parallel WSPR archive downloader
- Add solar-ingest: NOAA solar flux data ingestion
