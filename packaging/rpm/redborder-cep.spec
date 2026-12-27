Name:     redborder-cep
Version:  %{__version}
Release:  %{__release}%{?dist}

License:  GNU AGPLv3
URL:  https://github.com/redBorder/cep.git
Source0: %{name}-%{version}.tar.gz

BuildRequires: maven-openjdk17 java-17-openjdk-devel

Summary: redborder Complex Event Processor
Group: Services/Monitoring/Correlation
Requires: java-17-openjdk-headless

%description
%{summary}

%global debug_package %{nil}

%prep
%setup -qn %{name}-%{version}

%build
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
mvn -B clean package -Dcep.version=%{version}

%install
mkdir -p %{buildroot}/usr/lib/%{name}
install -D -m 644 target/cep-*-selfcontained.jar %{buildroot}/usr/lib/%{name}
mv %{buildroot}/usr/lib/%{name}/cep-*-selfcontained.jar %{buildroot}/usr/lib/%{name}/cep.jar
install -D -m 644 resources/systemd/redborder-cep.service %{buildroot}/usr/lib/systemd/system/redborder-cep.service

%clean
rm -rf %{buildroot}

%pre
getent group %{name} >/dev/null || groupadd -r %{name}
getent passwd %{name} >/dev/null || \
    useradd -r -g %{name} -d / -s /sbin/nologin \
    -c "User of %{name} service" %{name}
exit 0

%post
systemctl daemon-reload >/dev/null 2>&1 || :

%postun
systemctl daemon-reload >/dev/null 2>&1 || :

%files
%defattr(644,root,root)
/usr/lib/%{name}
/usr/lib/systemd/system/redborder-cep.service

%changelog
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.4.0-1
- Give the monitor page of the webui the version, uptime, heap, real lag, last event of each rule and the rules that could not start
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.3.0-1
- Only one engine of the cluster reads the events, the others wait to take over
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.2.1-1
- Update kafka-clients to 3.9.2
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.2.0-1
- Validate a rule and list the streams with the REST API (rule editor of the webui)
- Give the errors of a rule the lines of its execution plan
- Keep the state file when the built-in rules load
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.1.1-1
- Read only live events: the backlog of Kafka gave false detections
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.1.0-1
- Built-in detection rules (rules_dir) and the Detections stream (rb_cep); read the topics of the namespaces
* Sun Dec 27 2026 Miguel Negrón <manegron@redborder.com> - 4.0.0-1
- Siddhi 5, Java 17 and the current Kafka client; the service runs as redborder-cep
* Thu Mar 21 2024 Vicente Mesa <vimesa@redborder.com> - 2.0.0-1
- Don't build the debug package
* Tue Feb 8 2022 Javier Rodriguez  <javiercrg@redborder.com> - 1.0.1-1
* Fri Jun 17 2016 Carlos J. Mateos  <cjmateos@redborder.com> - 1.0.0-1
- first spec version
