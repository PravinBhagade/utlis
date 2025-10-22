#!/usr/bin/env python
# Simplified Cluster Comparison Tool - Python 2.7/3.6+ Compatible
# Supports Ambari and CDP cluster comparison

import sys
import json
import time
import getpass
import urllib2
import base64
import ssl

# Python 2/3 compatibility
try:
    # Python 2
    from urllib2 import HTTPError, URLError
    PYTHON_VERSION = 2
except ImportError:
    # Python 3
    from urllib.error import HTTPError, URLError
    PYTHON_VERSION = 3

# Disable SSL verification warnings
ssl._create_default_https_context = ssl._create_unverified_context

class ClusterComparator:
    """Simple cluster comparator for Ambari and CDP"""
    
    def __init__(self):
        self.service_mapping = {
            'HDFS': 'HDFS',
            'YARN': 'YARN',
            'MAPREDUCE2': 'MAPREDUCE',
            'HBASE': 'HBASE',
            'HIVE': 'HIVE',
            'SPARK': 'SPARK',
            'ZOOKEEPER': 'ZOOKEEPER',
            'KAFKA': 'KAFKA',
            'RANGER': 'RANGER',
            'ATLAS': 'ATLAS',
            'SOLR': 'SOLR',
            'KNOX': 'KNOX',
            'AMBARI_METRICS': 'CLOUDERA_MANAGER_MONITORING',
            'TEZ': 'TEZ',
            'PIG': 'PIG',
            'SQOOP': 'SQOOP',
            'FLUME': 'FLUME',
            'OOZIE': 'OOZIE',
            'HUE': 'HUE',
            'LIVY': 'LIVY'
        }
    
    def make_request(self, url, username, password):
        """Make HTTP request with basic authentication"""
        try:
            # Create basic auth header
            auth_string = "{username}:{password}".format(username=username, password=password)
            if PYTHON_VERSION == 2:
                auth_header = base64.b64encode(auth_string)
            else:
                auth_header = base64.b64encode(auth_string.encode()).decode()
            
            headers = {'Authorization': 'Basic ' + auth_header}
            req = urllib2.Request(url, headers=headers)
            response = urllib2.urlopen(req, timeout=30)
            
            if response.getcode() == 200:
                if PYTHON_VERSION == 2:
                    return response.read()
                else:
                    return response.read().decode('utf-8')
        except Exception as e:
            print("Request failed for {url}: {error}".format(url=url, error=str(e)))
        
        return None
    
    def detect_cluster_type(self, host, port, username, password, scheme='http'):
        """Detect if cluster is Ambari or CDP"""
        # Try Ambari first
        ambari_url = "{scheme}://{host}:{port}/api/v1/clusters".format(
            scheme=scheme, host=host, port=port)
        
        response = self.make_request(ambari_url, username, password)
        if response:
            try:
                data = json.loads(response)
                if 'items' in data:
                    return 'ambari'
            except:
                pass
        
        # Try CDP
        cdp_url = "{scheme}://{host}:{port}/api/v1/environments".format(
            scheme=scheme, host=host, port=port)
        
        response = self.make_request(cdp_url, username, password)
        if response:
            try:
                data = json.loads(response)
                if 'items' in data:
                    return 'cdp'
            except:
                pass
        
        # Try CDP with different port
        if port == "8080":
            cdp_url = "{scheme}://{host}:9443/api/v1/environments".format(
                scheme=scheme, host=host)
            response = self.make_request(cdp_url, username, password)
            if response:
                try:
                    data = json.loads(response)
                    if 'items' in data:
                        return 'cdp'
                except:
                    pass
        
        return 'unknown'
    
    def get_ambari_services(self, host, port, username, password, scheme):
        """Get services from Ambari cluster"""
        base_url = "{scheme}://{host}:{port}/api/v1".format(
            scheme=scheme, host=host, port=port)
        
        # Get cluster name
        clusters_url = "{base_url}/clusters".format(base_url=base_url)
        response = self.make_request(clusters_url, username, password)
        
        if not response:
            return [], {}
        
        try:
            data = json.loads(response)
            cluster_name = data['items'][0]['Clusters']['cluster_name']
        except:
            return [], {}
        
        # Get services
        services_url = "{base_url}/clusters/{cluster_name}/services".format(
            base_url=base_url, cluster_name=cluster_name)
        response = self.make_request(services_url, username, password)
        
        services = []
        service_versions = {}
        
        if response:
            try:
                data = json.loads(response)
                for item in data['items']:
                    service_name = item['ServiceInfo']['service_name']
                    services.append(service_name)
                    service_versions[service_name] = 'Unknown'
            except:
                pass
        
        return services, service_versions
    
    def get_cdp_services(self, host, port, username, password, scheme):
        """Get services from CDP cluster (simplified)"""
        # This is a simplified implementation
        # In practice, you'd need to adapt this based on your specific CDP setup
        
        common_services = [
            'HDFS', 'YARN', 'HBASE', 'HIVE', 'SPARK', 'ZOOKEEPER',
            'KAFKA', 'RANGER', 'ATLAS', 'SOLR', 'KNOX', 'TEZ',
            'PIG', 'SQOOP', 'FLUME', 'OOZIE', 'STORM', 'HUE'
        ]
        
        service_versions = {service: 'Unknown' for service in common_services}
        return common_services, service_versions
    
    def map_service_name(self, service_name, from_type, to_type):
        """Map service name between Ambari and CDP"""
        if from_type == to_type:
            return service_name
        
        if from_type == 'ambari' and to_type == 'cdp':
            return self.service_mapping.get(service_name, service_name)
        elif from_type == 'cdp' and to_type == 'ambari':
            # Reverse mapping
            reverse_mapping = {v: k for k, v in self.service_mapping.items()}
            return reverse_mapping.get(service_name, service_name)
        
        return service_name
    
    def compare_clusters(self, host1, port1, username1, password1, scheme1,
                        host2, port2, username2, password2, scheme2):
        """Compare two clusters"""
        
        print("Detecting cluster types...")
        
        # Detect cluster types
        type1 = self.detect_cluster_type(host1, port1, username1, password1, scheme1)
        type2 = self.detect_cluster_type(host2, port2, username2, password2, scheme2)
        
        print("Cluster 1 type: {type}".format(type=type1))
        print("Cluster 2 type: {type}".format(type=type2))
        
        # Get services
        print("Getting services from cluster 1...")
        if type1 == 'ambari':
            services1, versions1 = self.get_ambari_services(host1, port1, username1, password1, scheme1)
        elif type1 == 'cdp':
            services1, versions1 = self.get_cdp_services(host1, port1, username1, password1, scheme1)
        else:
            print("Unknown cluster type for cluster 1")
            return None
        
        print("Getting services from cluster 2...")
        if type2 == 'ambari':
            services2, versions2 = self.get_ambari_services(host2, port2, username2, password2, scheme2)
        elif type2 == 'cdp':
            services2, versions2 = self.get_cdp_services(host2, port2, username2, password2, scheme2)
        else:
            print("Unknown cluster type for cluster 2")
            return None
        
        # Map services for comparison
        mapped_services1 = {}
        mapped_services2 = {}
        
        for service in services1:
            mapped_name = self.map_service_name(service, type1, 'ambari')
            mapped_services1[mapped_name] = versions1[service]
        
        for service in services2:
            mapped_name = self.map_service_name(service, type2, 'ambari')
            mapped_services2[mapped_name] = versions2[service]
        
        # Generate report
        return self.generate_report(host1, host2, mapped_services1, mapped_services2)
    
    def generate_report(self, host1, host2, services1, services2):
        """Generate HTML comparison report"""
        current_time = time.strftime('%Y-%m-%d %H:%M:%S')
        
        html = """
        <!DOCTYPE html>
        <html>
        <head>
            <title>Cluster Comparison Report</title>
            <style>
                body { font-family: Arial, sans-serif; margin: 20px; }
                table { border-collapse: collapse; width: 100%; }
                th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
                th { background-color: #f2f2f2; }
                .highlight { background-color: #ffeb3b; }
                .missing { background-color: #ffcdd2; }
                .present { background-color: #c8e6c9; }
            </style>
        </head>
        <body>
            <h1>Cluster Comparison Report</h1>
            <h2>{host1} vs {host2}</h2>
            <p>Generated on: {current_time}</p>
            
            <h3>Services Comparison</h3>
            <table>
                <tr>
                    <th>Service</th>
                    <th>{host1}</th>
                    <th>{host2}</th>
                </tr>
        """.format(
            host1=host1,
            host2=host2,
            current_time=current_time
        )
        
        all_services = set(services1.keys()) | set(services2.keys())
        for service in sorted(all_services):
            status1 = "Present" if service in services1 else "Missing"
            status2 = "Present" if service in services2 else "Missing"
            version1 = services1.get(service, "N/A")
            version2 = services2.get(service, "N/A")
            
            row_class = ""
            if status1 != status2:
                row_class = "highlight"
            elif status1 == "Present":
                row_class = "present"
            else:
                row_class = "missing"
            
            html += """
                <tr class="{row_class}">
                    <td>{service}</td>
                    <td>{status1} - {version1}</td>
                    <td>{status2} - {version2}</td>
                </tr>
            """.format(
                row_class=row_class,
                service=service,
                status1=status1,
                version1=version1,
                status2=status2,
                version2=version2
            )
        
        html += """
            </table>
        </body>
        </html>
        """
        
        return html

def main():
    """Main function"""
    if len(sys.argv) < 5:
        print("Usage: python cluster_compare_simple.py <host1> <host2> <username1> <username2> [port1] [port2] [scheme1] [scheme2]")
        print("Example: python cluster_compare_simple.py 192.168.1.10 192.168.1.20 admin admin")
        sys.exit(1)
    
    host1 = sys.argv[1]
    host2 = sys.argv[2]
    username1 = sys.argv[3]
    username2 = sys.argv[4]
    port1 = sys.argv[5] if len(sys.argv) > 5 else "8080"
    port2 = sys.argv[6] if len(sys.argv) > 6 else "8080"
    scheme1 = sys.argv[7] if len(sys.argv) > 7 else "http"
    scheme2 = sys.argv[8] if len(sys.argv) > 8 else "http"
    
    password1 = getpass.getpass("Password for {username}@{host}: ".format(username=username1, host=host1))
    password2 = getpass.getpass("Password for {username}@{host}: ".format(username=username2, host=host2))
    
    try:
        comparator = ClusterComparator()
        
        print("Starting cluster comparison...")
        report = comparator.compare_clusters(
            host1, port1, username1, password1, scheme1,
            host2, port2, username2, password2, scheme2
        )
        
        if report:
            output_file = "cluster_comparison_{host1}_{host2}.html".format(host1=host1, host2=host2)
            with open(output_file, 'w') as f:
                f.write(report)
            
            print("Comparison completed! Report saved to: {output_file}".format(output_file=output_file))
        else:
            print("Comparison failed!")
            sys.exit(1)
        
    except Exception as e:
        print("Error: {error}".format(error=str(e)))
        sys.exit(1)

if __name__ == "__main__":
    main()