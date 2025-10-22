#!/usr/bin/env python3
# Compare an Ambari cluster with a CDP (Cloudera Manager) cluster
# Generates an HTML report similar to cluster_compare.py

import sys
import os
import io
import zipfile
import tarfile
import json
import time
import getpass
import warnings
import re
from collections import OrderedDict
from xml.etree import ElementTree as ET

try:
    import requests
except Exception:
    print("Error: The 'requests' package is required.", file=sys.stderr)
    sys.exit(2)

from requests.packages.urllib3.exceptions import InsecureRequestWarning
warnings.simplefilter('ignore', InsecureRequestWarning)

# ================= User-editable defaults =================
MASKED_KEYS_EXACT = {
    'oozie.service.JPAService.jdbc.password',
    'javax.jdo.option.ConnectionPassword',
}
# Also mask values for any key containing these substrings (case-insensitive)
MASKED_KEYS_SUBSTR = ['password', 'secret', 'passphrase', 'pwd', 'token']

AMBARI_DEFAULTS = {
    'username': 'admin',
    'port': '8080',
    'scheme': 'http',
}
CM_DEFAULTS = {
    'username': 'admin',
    'port': '7180',
    'scheme': 'http',
}

# ================= Utilities =================

def mask_value_if_needed(key: str, value: str) -> str:
    k = (key or '').strip()
    if k in MASKED_KEYS_EXACT:
        return '[*** Masked ***]'
    lk = k.lower()
    for sub in MASKED_KEYS_SUBSTR:
        if sub in lk:
            return '[*** Masked ***]'
    return value


def print_line(out, line: str):
    out.write(line + '\n')


def print_styles(out):
    # Reuse similar style to cluster_compare.py
    styles = '''<style>
    div { padding: 0px 20px 20px 20px; }
    h1,h2,h3,h4,h5,h6 { font-family: Georgia, Georgia, serif; }
    a { font-family: Georgia, Georgia, serif; }
    p { font-family: Georgia, Georgia, serif; }
    th { font-family: 'Palatino Linotype', 'Book Antiqua', Palatino, serif; text-align: left; color: white; background-color: #4CAF50; border-bottom: 1px solid #ddd; padding: 5px; }
    th.sub { text-align: left; }
    th.subright { text-align: right; }
    tr { border-bottom: 1px solid #ddd; }
    tr.alternate { border-bottom: 0px solid #ddd; }
    td { font-family: 'Palatino Linotype', 'Book Antiqua', Palatino, serif; padding-left: 5px; padding-right: 5px; vertical-align: top; word-wrap: break-word; }
    td.highlight { background-color: #f89e90; border-bottom: 1px solid #ddd; }
    td.exists { background-color: #f9a562; border-bottom: 1px solid #ddd; }
    td.dummy { background-color: #90cc92; border-bottom: 1px solid #ddd; }
    td.different { background-color: #f89e90; border-bottom: 1px solid #ddd; }
    td.extproperty { border-bottom: 1px solid #ddd; }
    td.separator { background-color: #4CAF50; padding: 1px; }
    table { table-layout: fixed; border-collapse: collapse; border: 1px solid #ddd; width: 100%; box-shadow: 0 0 15px #666; }
    tr:nth-child(even) { background-color: #f2f2f2; }
    tr.alternate:nth-child(even) { background-color: #f5f5f5; }
    </style>'''
    print_line(out, styles)


def calc_diff_rows(left: str, right: str):
    import difflib
    if isinstance(left, bytes):
        left = left.decode('utf-8', errors='replace')
    if isinstance(right, bytes):
        right = right.decode('utf-8', errors='replace')
    left_list = left.splitlines()
    right_list = right.splitlines()
    d = difflib.Differ()
    diff = d.compare(left_list, right_list)
    rows = []
    prev = ''
    for line in diff:
        op = line[:1]
        text = line[1:].strip()
        if op == '-':
            rows.append((text, 'exists', '', 'dummy'))
        elif op == '+':
            if prev == '?':
                l, lh, r, rh = rows[-1]
                rows[-1] = (l, 'different', text, 'different')
            else:
                rows.append(('', 'dummy', text, 'exists'))
        elif op == ' ':
            rows.append((text, '', text, ''))
        prev = op
    return rows


def write_header(out, cluster_a_heading: str, cluster_b_heading: str):
    heading = f'Cluster comparison - {cluster_a_heading} and {cluster_b_heading}'
    print_line(out, '<!DOCTYPE html>')
    print_line(out, '<html>')
    print_line(out, '<head>')
    print_line(out, f'<title>{heading}</title>')
    print_styles(out)
    print_line(out, '</head>')
    print_line(out, '<body>')
    print_line(out, '<div class="pagePadding">')
    print_line(out, f'<h1></br>{heading}</h1>')
    print_line(out, f'<p>Generated on : {time.strftime("%a, %d %b %Y %I:%M %p")}</p>')


def write_footer(out):
    print_line(out, '</div>')
    print_line(out, '<body>')
    print_line(out, '<html>')


def write_service_table(out, cluster_a_heading, cluster_b_heading, service_ver_a: dict, cfg_a: dict, service_ver_b: dict, cfg_b: dict):
    print_line(out, '<h1></br>Installed Services</h1>')
    print_line(out, '<table>')
    print_line(out, '<tr>')
    print_line(out, '<th width="14%" rowspan="2">Service</th>')
    print_line(out, f'<th width="43%" colspan="3">{cluster_a_heading}</th>')
    print_line(out, f'<th width="43%" colspan="3">{cluster_b_heading}</th>')
    print_line(out, '</tr>')
    print_line(out, '<tr>')
    print_line(out, '<th width="10%">Installed?</th>')
    print_line(out, '<th width="20%">Config Groups</th>')
    print_line(out, '<th width="13%">Stack (Version)</th>')
    print_line(out, '<th width="10%">Installed?</th>')
    print_line(out, '<th width="20%">Config Groups</th>')
    print_line(out, '<th width="13%">Stack (Version)</th>')
    print_line(out, '</tr>')

    merged = sorted(set(list(service_ver_a.keys()) + list(service_ver_b.keys())))
    for service in merged:
        class_tag = ''
        colA1 = colB1 = '-'
        grpA = grpB = 'Default'
        verA = verB = '-'
        if service in service_ver_a:
            colA1 = 'Yes'
            verA = service_ver_a[service]
        if service in service_ver_b:
            colB1 = 'Yes'
            verB = service_ver_b[service]
        if colA1 != colB1:
            class_tag = 'class="highlight"'
        print_line(out, '<tr>')
        print_line(out, f'<td {class_tag}><a href="#{service}">{service}</a></td>')
        print_line(out, f'<td {class_tag}>{colA1}</td>')
        print_line(out, f'<td {class_tag}>Default</td>')
        print_line(out, f'<td {class_tag}>{verA}</td>')
        print_line(out, f'<td {class_tag}>{colB1}</td>')
        print_line(out, f'<td {class_tag}>Default</td>')
        print_line(out, f'<td {class_tag}>{verB}</td>')
        print_line(out, '</tr>')
    print_line(out, '</table>')
    return merged


def write_compare_table(out, service: str, type_name: str, propsA: dict, propsB: dict, cluster_a_heading: str, cluster_b_heading: str):
    merged_keys = sorted(set(list(propsA.keys()) + list(propsB.keys())))
    if merged_keys is None:
        return
    print_line(out, '<table>')
    print_line(out, '<tr>')
    print_line(out, f'<th width="24%">{service} : {type_name}</th>')
    print_line(out, f'<th width="38%">{cluster_a_heading}</th>')
    print_line(out, f'<th width="38%">{cluster_b_heading}</th>')
    print_line(out, '</tr>')

    extended = []
    atleast_one = False
    for key in merged_keys:
        vA = propsA.get(key, '*** Not Configured ***')
        vB = propsB.get(key, '*** Not Configured ***')
        # line-by-line diff for multi-line
        if '\n' in str(vA) or '\n' in str(vB):
            extended.append((key, calc_diff_rows(str(vA), str(vB))))
        else:
            atleast_one = True
            class_tag = '' if vA == vB else 'class="highlight"'
            print_line(out, '<tr>')
            print_line(out, f'<td {class_tag} width="500">{key}</td>')
            print_line(out, f'<td {class_tag}>{str(vA).strip().replace("\n","</br>")}</td>')
            print_line(out, f'<td {class_tag}>{str(vB).strip().replace("\n","</br>")}</td>')
            print_line(out, '</tr>')

    for prop, diff_rows in extended:
        if atleast_one:
            print_line(out, '<tr>')
            print_line(out, '<td colspan="3" class="separator"></td>')
            print_line(out, '</tr>')
        # extended rows
        first_row = True
        no_rows = len(diff_rows)
        for l, hl, r, hr in diff_rows:
            l = l or '&nbsp;'
            r = r or '&nbsp;'
            print_line(out, '<tr class="alternate">')
            if first_row:
                print_line(out, f'<td class="extproperty" rowspan="{no_rows}">{prop}</td>')
                first_row = False
            print_line(out, f'<td class="{hl}">{l}</td>')
            print_line(out, f'<td class="{hr}">{r}</td>')
            print_line(out, '</tr>')
    print_line(out, '</table>')


def write_all_types(out, merged_services, cfgA: dict, cfgB: dict, cluster_a_heading: str, cluster_b_heading: str):
    service_count = 1
    for service in merged_services:
        print_line(out, f'<h2 id="{service}"></br>{service_count}. {service} Service Configurations</h2>')
        typesA = cfgA.get(service, {}).get('Default', {})
        typesB = cfgB.get(service, {}).get('Default', {})
        merged_types = sorted(set(list(typesA.keys()) + list(typesB.keys())))
        type_count = 1
        for t in merged_types:
            print_line(out, f'<h3></br>{service_count}.{type_count}. {service} : {t}</h3>')
            propsA = typesA.get(t, {})
            propsB = typesB.get(t, {})
            write_compare_table(out, service, t, propsA, propsB, cluster_a_heading, cluster_b_heading)
            type_count += 1
        service_count += 1


# ================= Ambari client (subset reused) =================

def ambari_get(url: str, username: str, password: str) -> dict:
    r = requests.get(url, auth=(username, password), verify=False)
    if r.status_code != 200:
        raise RuntimeError(f"Ambari API error {r.status_code} for {url}")
    return r.json()


def ambari_get_cluster_name(host, port, username, password, scheme) -> str:
    url = f"{scheme}://{host}:{port}/api/v1/clusters/"
    data = ambari_get(url, username, password)
    return data['items'][0]['Clusters']['cluster_name']


def ambari_get_services(host, port, username, password, cluster, scheme) -> list:
    url = f"{scheme}://{host}:{port}/api/v1/clusters/{cluster}/services"
    data = ambari_get(url, username, password)
    services = []
    for item in data.get('items', []):
        services.append(str(item['ServiceInfo']['service_name']))
    return services


def ambari_get_service_versions(host, port, username, password, cluster, scheme) -> dict:
    base_url = f"{scheme}://{host}:{port}/api/v1"
    services = ambari_get_services(host, port, username, password, cluster, scheme)
    service_details = ambari_get(f"{base_url}/clusters/{cluster}", username, password)['Clusters'].get('desired_service_config_versions', {})
    ver_map = {}
    for svc in services:
        try:
            stack, stack_version = str(service_details[svc][0]['stack_id']).split('-', 2)
            svc_url = f"{base_url}/stacks/{stack}/versions/{stack_version}/services/{svc}"
            version = ambari_get(svc_url, username, password)['StackServices']['service_version']
            ver_map[svc] = f"{stack}-{stack_version} (V {version})"
        except Exception:
            ver_map[svc] = 'Unknown'
    return ver_map


def ambari_get_all_configs(host, port, username, password, cluster, services, scheme) -> dict:
    base_url = f"{scheme}://{host}:{port}/api/v1/clusters/{cluster}"
    url_tpl = base_url + '/configurations/service_config_versions?service_name.in(%s)&is_current=true'
    result = {}
    for svc in services:
        items = ambari_get(url_tpl % (svc), username, password).get('items', [])
        groups = {}
        for y in items:
            types_map = {}
            group_name = 'Default' if y.get('group_id') == -1 else y.get('group_name', 'Default')
            for z in y.get('configurations', []):
                props = {k: mask_value_if_needed(k, v) for k, v in (z.get('properties') or {}).items()}
                types_map[z['type']] = props
            groups[group_name] = types_map
        result[svc] = groups
    return result


# ================= Cloudera Manager (CDP) client =================

class CMClient:
    def __init__(self, host: str, port: str, username: str, password: str, scheme: str):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.scheme = scheme
        self.api_version = None

    def _get(self, path: str, stream: bool = False):
        url = f"{self.scheme}://{self.host}:{self.port}{path}"
        r = requests.get(url, auth=(self.username, self.password), verify=False, stream=stream)
        if r.status_code != 200:
            raise RuntimeError(f"CM API error {r.status_code} for {url}")
        return r

    def detect_api_version(self) -> str:
        if self.api_version:
            return self.api_version
        # /api/version returns like 'v19'
        r = self._get('/api/version')
        ver = r.text.strip()
        if not ver.startswith('v'):
            # Fallback to common recent version
            ver = 'v32'
        self.api_version = ver
        return ver

    def get_clusters(self) -> list:
        v = self.detect_api_version()
        data = self._get(f'/api/{v}/clusters').json()
        return [c['name'] for c in data.get('items', [])]

    def get_cluster_version(self, cluster: str) -> str:
        v = self.detect_api_version()
        data = self._get(f'/api/{v}/clusters/{cluster}').json()
        # Try a few fields that may exist across versions
        for key in ['fullVersion', 'displayVersion', 'version']:  # fallbacks
            if key in data:
                return str(data[key])
        return 'Unknown'

    def list_services(self, cluster: str) -> list:
        v = self.detect_api_version()
        data = self._get(f'/api/{v}/clusters/{cluster}/services').json()
        # return list of dicts with 'name' and 'type'
        return [{'name': s['name'], 'type': s.get('type', s['name']).upper()} for s in data.get('items', [])]

    def fetch_client_config(self, cluster: str, service_name: str) -> bytes:
        v = self.detect_api_version()
        # This returns a zip (binary); some versions may return octet-stream
        r = self._get(f'/api/{v}/clusters/{cluster}/services/{service_name}/clientConfig', stream=True)
        return r.content


def parse_properties_bytes(b: bytes) -> dict:
    text = b.decode('utf-8', errors='replace')
    props = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        # simple key=value, allow = or :
        m = re.match(r'([^:=\s]+)\s*[:=]\s*(.*)$', line)
        if not m:
            continue
        key, val = m.group(1), m.group(2)
        props[key] = val
    return props


def parse_hadoop_xml_bytes(b: bytes) -> dict:
    props = {}
    try:
        root = ET.fromstring(b)
    except ET.ParseError:
        return props
    for prop in root.findall('property'):
        name_el = prop.find('name')
        value_el = prop.find('value')
        if name_el is None:
            continue
        key = (name_el.text or '').strip()
        val = (value_el.text or '') if value_el is not None else ''
        props[key] = val
    return props


def extract_config_types_from_archive(archive_bytes: bytes) -> dict:
    """
    Returns mapping: { type_name (e.g. 'core-site') : {key: value, ...}, ... }
    Supports zip and tar archives.
    """
    buf = io.BytesIO(archive_bytes)
    types = {}

    def process_member(name: str, data: bytes):
        base = os.path.basename(name)
        lower = base.lower()
        # Detect type name from filename
        type_name = None
        if lower.endswith('-site.xml'):
            type_name = base[:-len('.xml')]
            props = parse_hadoop_xml_bytes(data)
        elif lower.endswith('.properties') or lower.endswith('.cfg') or lower.endswith('.conf'):
            type_name = base
            props = parse_properties_bytes(data)
        else:
            return
        # mask sensitive
        masked = {k: mask_value_if_needed(k, v) for k, v in props.items()}
        if type_name not in types:
            types[type_name] = {}
        types[type_name].update(masked)

    # Try zip first
    try:
        with zipfile.ZipFile(buf) as zf:
            for zi in zf.infolist():
                if zi.is_dir():
                    continue
                with zf.open(zi) as f:
                    data = f.read()
                    process_member(zi.filename, data)
        return types
    except zipfile.BadZipFile:
        pass

    # Try tar (gz)
    buf.seek(0)
    try:
        with tarfile.open(fileobj=buf, mode='r:*') as tf:
            for ti in tf.getmembers():
                if not ti.isfile():
                    continue
                f = tf.extractfile(ti)
                if not f:
                    continue
                data = f.read()
                process_member(ti.name, data)
        return types
    except tarfile.ReadError:
        pass

    return types


def build_cm_config_data(cm: CMClient, cluster: str) -> (dict, dict):
    services = cm.list_services(cluster)
    cfg_by_service = {}
    ver_map = {}
    cluster_version = cm.get_cluster_version(cluster)
    cluster_version_label = f"CDP ({cluster_version})" if cluster_version != 'Unknown' else 'CDP'

    for s in services:
        svc_name = s['name']
        svc_type = s['type']  # e.g., HDFS, YARN, HIVE
        try:
            archive = cm.fetch_client_config(cluster, svc_name)
            type_map = extract_config_types_from_archive(archive)
        except Exception:
            type_map = {}
        # Structure similar to Ambari: service -> {'Default': {type: {k:v}}}
        cfg_by_service.setdefault(svc_type, {})['Default'] = type_map
        ver_map[svc_type] = cluster_version_label
    return cfg_by_service, ver_map


# ================= Main =================

def usage(prog):
    print(f"Usage: {prog} <ambariHost> <cmHost> [ambariUser] [cmUser] [ambariCluster] [cmCluster] [ambariPort] [cmPort] [ambariScheme] [cmScheme]", file=sys.stderr)
    print("\nExamples:", file=sys.stderr)
    print(f"  {prog} ambari.example.com cm.example.com", file=sys.stderr)
    print(f"  {prog} ambari.example.com cm.example.com admin admin CLUSTER1 Cluster1 8080 7180 https https", file=sys.stderr)
    print("\nNotes:", file=sys.stderr)
    print("  - If cluster names are omitted, the first cluster on each manager is used.", file=sys.stderr)
    print("  - Default Ambari creds/scheme/port: admin/http/8080", file=sys.stderr)
    print("  - Default CM creds/scheme/port: admin/http/7180", file=sys.stderr)


def main():
    if len(sys.argv) < 3:
        usage(sys.argv[0])
        sys.exit(2)

    ambari_host = sys.argv[1]
    cm_host = sys.argv[2]

    ambari_user = sys.argv[3] if len(sys.argv) > 3 else AMBARI_DEFAULTS['username']
    cm_user = sys.argv[4] if len(sys.argv) > 4 else CM_DEFAULTS['username']

    ambari_cluster = sys.argv[5] if len(sys.argv) > 5 else ''
    cm_cluster = sys.argv[6] if len(sys.argv) > 6 else ''

    ambari_port = sys.argv[7] if len(sys.argv) > 7 else AMBARI_DEFAULTS['port']
    cm_port = sys.argv[8] if len(sys.argv) > 8 else CM_DEFAULTS['port']

    ambari_scheme = sys.argv[9] if len(sys.argv) > 9 else AMBARI_DEFAULTS['scheme']
    cm_scheme = sys.argv[10] if len(sys.argv) > 10 else CM_DEFAULTS['scheme']

    ambari_password = getpass.getpass(f'Ambari password for {ambari_host} [{ambari_user}]: ') or 'admin'
    cm_password = getpass.getpass(f'CM password for {cm_host} [{cm_user}]: ') or 'admin'

    # Resolve clusters
    if not ambari_cluster:
        try:
            ambari_cluster = ambari_get_cluster_name(ambari_host, ambari_port, ambari_user, ambari_password, ambari_scheme)
        except Exception as e:
            print(f"Error fetching Ambari cluster name: {e}", file=sys.stderr)
            sys.exit(2)

    cm_client = CMClient(cm_host, cm_port, cm_user, cm_password, cm_scheme)
    if not cm_cluster:
        try:
            clusters = cm_client.get_clusters()
            if not clusters:
                print("No clusters found on CM host", file=sys.stderr)
                sys.exit(2)
            cm_cluster = clusters[0]
        except Exception as e:
            print(f"Error fetching CM clusters: {e}", file=sys.stderr)
            sys.exit(2)

    cluster_a_heading = f"{ambari_cluster} (Ambari: {ambari_host})"
    cluster_b_heading = f"{cm_cluster} (CDP CM: {cm_host})"

    # Build Ambari side
    try:
        ambari_ver_map = ambari_get_service_versions(ambari_host, ambari_port, ambari_user, ambari_password, ambari_cluster, ambari_scheme)
        ambari_cfg = ambari_get_all_configs(ambari_host, ambari_port, ambari_user, ambari_password, ambari_cluster, list(ambari_ver_map.keys()), ambari_scheme)
    except Exception as e:
        print(f"Error fetching from Ambari: {e}", file=sys.stderr)
        sys.exit(2)

    # Build CM side
    try:
        cm_cfg, cm_ver_map = build_cm_config_data(cm_client, cm_cluster)
    except Exception as e:
        print(f"Error fetching from CM: {e}", file=sys.stderr)
        sys.exit(2)

    out_filename = f"{ambari_cluster}-{cm_cluster}-ambari-cdp.html"
    with open(out_filename, 'w') as out:
        write_header(out, cluster_a_heading, cluster_b_heading)
        merged_services = write_service_table(out, cluster_a_heading, cluster_b_heading, ambari_ver_map, ambari_cfg, cm_ver_map, cm_cfg)
        print_line(out, '<h1></br>Service: Config Type - Comparison</h1>')
        print_line(out, "<p>Note:</br>The comparison is done only for the 'Default' Config Group.</p>")
        write_all_types(out, merged_services, ambari_cfg, cm_cfg, cluster_a_heading, cluster_b_heading)
        write_footer(out)

    print("\nComparison completed successfully!")
    print(f"Your report is saved to: {out_filename}")
    print("Open that file in your browser to view the results.\n")


if __name__ == '__main__':
    main()
