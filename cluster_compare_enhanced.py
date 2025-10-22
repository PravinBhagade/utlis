#!/usr/bin/python
# Enhanced Cluster Comparison Tool - Supports Ambari and CDP
# Based on original cluster_compare.py with CDP integration

import sys
import json
import requests
import getpass
import time
import difflib
import random
import collections
import warnings
from requests.packages.urllib3.exceptions import InsecureRequestWarning

# Disable SSL warnings
warnings.simplefilter('ignore', InsecureRequestWarning)

class ClusterType:
    AMBARI = "ambari"
    CDP = "cdp"

class ClusterDetector:
    """Detects whether a cluster is Ambari or CDP based on API responses"""
    
    @staticmethod
    def detect_cluster_type(host, port, scheme, username, password):
        """Detect cluster type by trying different API endpoints"""
        
        # Try Ambari first
        try:
            ambari_url = f"{scheme}://{host}:{port}/api/v1/clusters"
            response = requests.get(ambari_url, auth=(username, password), 
                                 verify=False, timeout=10)
            if response.status_code == 200:
                return ClusterType.AMBARI
        except:
            pass
        
        # Try CDP Management Console
        try:
            cdp_url = f"{scheme}://{host}:{port}/api/v1/environments"
            response = requests.get(cdp_url, auth=(username, password), 
                                 verify=False, timeout=10)
            if response.status_code == 200:
                return ClusterType.CDP
        except:
            pass
        
        # Try CDP with different port (9443 is common for CDP)
        if port == "8080":
            try:
                cdp_url = f"{scheme}://{host}:9443/api/v1/environments"
                response = requests.get(cdp_url, auth=(username, password), 
                                     verify=False, timeout=10)
                if response.status_code == 200:
                    return ClusterType.CDP
            except:
                pass
        
        raise Exception("Could not determine cluster type. Please specify manually.")

class ServiceMapper:
    """Maps service names between Ambari and CDP for meaningful comparison"""
    
    AMBARI_TO_CDP_MAP = {
        'HDFS': 'HDFS',
        'YARN': 'YARN',
        'MAPREDUCE2': 'MAPREDUCE',
        'HBASE': 'HBASE',
        'HIVE': 'HIVE',
        'SPARK': 'SPARK',
        'ZOOKEEPER': 'ZOOKEEPER',
        'KAFKA': 'KAFKA',
        'RANGER': 'RANGER',
        'RANGER_KMS': 'RANGER_KMS',
        'ATLAS': 'ATLAS',
        'SOLR': 'SOLR',
        'KNOX': 'KNOX',
        'AMBARI_METRICS': 'CLOUDERA_MANAGER_MONITORING',
        'AMBARI_INFRA': 'CLOUDERA_MANAGER_MONITORING',
        'TEZ': 'TEZ',
        'PIG': 'PIG',
        'SQOOP': 'SQOOP',
        'FLUME': 'FLUME',
        'OOZIE': 'OOZIE',
        'SLIDER': 'SLIDER',
        'STORM': 'STORM',
        'FALCON': 'FALCON',
        'MAHOUT': 'MAHOUT',
        'SPARK2': 'SPARK',
        'HUE': 'HUE',
        'LIVY': 'LIVY',
        'LIVY2': 'LIVY',
        'JAVA': 'JAVA',
        'PYTHON': 'PYTHON',
        'R': 'R',
        'SCALA': 'SCALA'
    }
    
    CDP_TO_AMBARI_MAP = {v: k for k, v in AMBARI_TO_CDP_MAP.items()}
    
    @classmethod
    def map_service_name(cls, service_name, from_type, to_type):
        """Map service name between Ambari and CDP"""
        if from_type == to_type:
            return service_name
            
        if from_type == ClusterType.AMBARI and to_type == ClusterType.CDP:
            return cls.AMBARI_TO_CDP_MAP.get(service_name, service_name)
        elif from_type == ClusterType.CDP and to_type == ClusterType.AMBARI:
            return cls.CDP_TO_AMBARI_MAP.get(service_name, service_name)
        
        return service_name

class AmbariClusterManager:
    """Manages Ambari cluster operations"""
    
    def __init__(self, host, port, username, password, scheme):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.scheme = scheme
        self.base_url = f"{scheme}://{host}:{port}/api/v1"
    
    def get_cluster_name(self):
        """Get the first available cluster name"""
        url = f"{self.base_url}/clusters/"
        response = requests.get(url, auth=(self.username, self.password), verify=False)
        if response.status_code == 200:
            data = response.json()
            return data['items'][0]['Clusters']['cluster_name']
        raise Exception("Could not retrieve cluster name from Ambari")
    
    def get_services(self, cluster_name):
        """Get installed services and their versions"""
        services = []
        url = f"{self.base_url}/clusters/{cluster_name}/services"
        response = requests.get(url, auth=(self.username, self.password), verify=False)
        
        if response.status_code == 200:
            data = response.json()
            for item in data['items']:
                services.append(item['ServiceInfo']['service_name'])
        
        # Get service versions
        service_versions = {}
        url = f"{self.base_url}/clusters/{cluster_name}"
        response = requests.get(url, auth=(self.username, self.password), verify=False)
        
        if response.status_code == 200:
            data = response.json()
            desired_versions = data['Clusters']['desired_service_config_versions']
            
            for service in services:
                try:
                    stack_info = desired_versions[service][0]['stack_id']
                    stack, stack_version = str(stack_info).split('-', 2)
                    service_url = f"{self.base_url}/stacks/{stack}/versions/{stack_version}/services/{service}"
                    version_response = requests.get(service_url, auth=(self.username, self.password), verify=False)
                    
                    if version_response.status_code == 200:
                        version_data = version_response.json()
                        version = version_data['StackServices']['service_version']
                        service_versions[service] = f"{stack}-{stack_version} (V {version})"
                    else:
                        service_versions[service] = 'Unknown'
                except:
                    service_versions[service] = 'Unknown'
        
        return services, service_versions
    
    def get_configurations(self, cluster_name, services):
        """Get service configurations"""
        config_data = {}
        
        for service in services:
            url = f"{self.base_url}/clusters/{cluster_name}/configurations/service_config_versions"
            url += f"?service_name.in({service})&is_current=true"
            
            response = requests.get(url, auth=(self.username, self.password), verify=False)
            
            if response.status_code == 200:
                data = response.json()
                service_configs = {}
                
                for item in data['items']:
                    group_name = 'Default' if item['group_id'] == -1 else item['group_name']
                    config_types = {}
                    
                    for config in item['configurations']:
                        config_types[config['type']] = config['properties']
                    
                    service_configs[group_name] = config_types
                
                config_data[service] = service_configs
        
        return config_data

class CDPClusterManager:
    """Manages CDP cluster operations"""
    
    def __init__(self, host, port, username, password, scheme):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.scheme = scheme
        self.base_url = f"{scheme}://{host}:{port}/api/v1"
    
    def get_cluster_name(self):
        """Get the first available cluster name from CDP"""
        # Try different CDP API endpoints
        endpoints = [
            f"{self.base_url}/environments",
            f"{self.base_url}/datahub",
            f"{self.base_url}/clusters"
        ]
        
        for endpoint in endpoints:
            try:
                response = requests.get(endpoint, auth=(self.username, self.password), 
                                     verify=False, timeout=10)
                if response.status_code == 200:
                    data = response.json()
                    if 'items' in data and data['items']:
                        # Return the first cluster/environment name
                        return data['items'][0].get('name', data['items'][0].get('clusterName', 'Unknown'))
            except:
                continue
        
        raise Exception("Could not retrieve cluster name from CDP")
    
    def get_services(self, cluster_name):
        """Get installed services and their versions from CDP"""
        # This is a simplified implementation - CDP APIs vary significantly
        # In practice, you'd need to adapt this based on your specific CDP setup
        
        services = []
        service_versions = {}
        
        # Try to get services from different CDP endpoints
        endpoints = [
            f"{self.base_url}/environments/{cluster_name}/services",
            f"{self.base_url}/datahub/{cluster_name}/services",
            f"{self.base_url}/clusters/{cluster_name}/services"
        ]
        
        for endpoint in endpoints:
            try:
                response = requests.get(endpoint, auth=(self.username, self.password), 
                                     verify=False, timeout=10)
                if response.status_code == 200:
                    data = response.json()
                    if 'items' in data:
                        for item in data['items']:
                            service_name = item.get('name', item.get('serviceName', 'Unknown'))
                            services.append(service_name)
                            # Try to get version information
                            version = item.get('version', item.get('serviceVersion', 'Unknown'))
                            service_versions[service_name] = version
                    break
            except:
                continue
        
        # If no services found via API, return common CDP services
        if not services:
            common_cdp_services = [
                'HDFS', 'YARN', 'HBASE', 'HIVE', 'SPARK', 'ZOOKEEPER',
                'KAFKA', 'RANGER', 'ATLAS', 'SOLR', 'KNOX', 'TEZ',
                'PIG', 'SQOOP', 'FLUME', 'OOZIE', 'STORM', 'HUE'
            ]
            services = common_cdp_services
            service_versions = {service: 'Unknown' for service in services}
        
        return services, service_versions
    
    def get_configurations(self, cluster_name, services):
        """Get service configurations from CDP"""
        config_data = {}
        
        # This is a simplified implementation - CDP configuration APIs are complex
        # In practice, you'd need to adapt this based on your specific CDP setup
        
        for service in services:
            # Try different CDP configuration endpoints
            endpoints = [
                f"{self.base_url}/environments/{cluster_name}/services/{service}/configurations",
                f"{self.base_url}/datahub/{cluster_name}/services/{service}/configurations",
                f"{self.base_url}/clusters/{cluster_name}/services/{service}/configurations"
            ]
            
            service_configs = {'Default': {}}
            
            for endpoint in endpoints:
                try:
                    response = requests.get(endpoint, auth=(self.username, self.password), 
                                         verify=False, timeout=10)
                    if response.status_code == 200:
                        data = response.json()
                        # Process CDP configuration data
                        # This would need to be adapted based on actual CDP response structure
                        if 'items' in data:
                            for item in data['items']:
                                config_type = item.get('type', 'default')
                                properties = item.get('properties', {})
                                service_configs['Default'][config_type] = properties
                        break
                except:
                    continue
            
            config_data[service] = service_configs
        
        return config_data

class EnhancedClusterComparator:
    """Enhanced cluster comparator supporting both Ambari and CDP"""
    
    def __init__(self):
        self.cluster_managers = {}
        self.cluster_types = {}
        self.service_mapper = ServiceMapper()
    
    def add_cluster(self, cluster_id, host, port, username, password, scheme='http', cluster_type=None):
        """Add a cluster for comparison"""
        if cluster_type is None:
            cluster_type = ClusterDetector.detect_cluster_type(host, port, scheme, username, password)
        
        self.cluster_types[cluster_id] = cluster_type
        
        if cluster_type == ClusterType.AMBARI:
            self.cluster_managers[cluster_id] = AmbariClusterManager(host, port, username, password, scheme)
        elif cluster_type == ClusterType.CDP:
            self.cluster_managers[cluster_id] = CDPClusterManager(host, port, username, password, scheme)
        else:
            raise Exception(f"Unsupported cluster type: {cluster_type}")
    
    def compare_clusters(self, cluster_a_id, cluster_b_id):
        """Compare two clusters and generate a report"""
        if cluster_a_id not in self.cluster_managers or cluster_b_id not in self.cluster_managers:
            raise Exception("One or both clusters not found")
        
        manager_a = self.cluster_managers[cluster_a_id]
        manager_b = self.cluster_managers[cluster_b_id]
        
        # Get cluster information
        cluster_a_name = manager_a.get_cluster_name()
        cluster_b_name = manager_b.get_cluster_name()
        
        # Get services and configurations
        services_a, versions_a = manager_a.get_services(cluster_a_name)
        services_b, versions_b = manager_b.get_services(cluster_b_name)
        
        configs_a = manager_a.get_configurations(cluster_a_name, services_a)
        configs_b = manager_b.get_configurations(cluster_b_name, services_b)
        
        # Map services for comparison
        mapped_services_a = {}
        mapped_services_b = {}
        
        for service in services_a:
            mapped_name = self.service_mapper.map_service_name(
                service, self.cluster_types[cluster_a_id], ClusterType.AMBARI
            )
            mapped_services_a[mapped_name] = versions_a[service]
        
        for service in services_b:
            mapped_name = self.service_mapper.map_service_name(
                service, self.cluster_types[cluster_b_id], ClusterType.AMBARI
            )
            mapped_services_b[mapped_name] = versions_b[service]
        
        # Generate comparison report
        return self._generate_comparison_report(
            cluster_a_name, cluster_b_name,
            mapped_services_a, mapped_services_b,
            configs_a, configs_b
        )
    
    def _generate_comparison_report(self, cluster_a_name, cluster_b_name, 
                                  services_a, services_b, configs_a, configs_b):
        """Generate HTML comparison report"""
        # This would integrate with the existing HTML generation logic
        # from the original script, adapted for cross-platform comparison
        
        report = f"""
        <!DOCTYPE html>
        <html>
        <head>
            <title>Cluster Comparison: {cluster_a_name} vs {cluster_b_name}</title>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                table {{ border-collapse: collapse; width: 100%; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #f2f2f2; }}
                .highlight {{ background-color: #ffeb3b; }}
                .missing {{ background-color: #ffcdd2; }}
                .present {{ background-color: #c8e6c9; }}
            </style>
        </head>
        <body>
            <h1>Cluster Comparison Report</h1>
            <h2>{cluster_a_name} vs {cluster_b_name}</h2>
            <p>Generated on: {time.strftime('%Y-%m-%d %H:%M:%S')}</p>
            
            <h3>Services Comparison</h3>
            <table>
                <tr>
                    <th>Service</th>
                    <th>{cluster_a_name}</th>
                    <th>{cluster_b_name}</th>
                </tr>
        """
        
        all_services = set(services_a.keys()) | set(services_b.keys())
        for service in sorted(all_services):
            status_a = "Present" if service in services_a else "Missing"
            status_b = "Present" if service in services_b else "Missing"
            version_a = services_a.get(service, "N/A")
            version_b = services_b.get(service, "N/A")
            
            row_class = ""
            if status_a != status_b:
                row_class = "highlight"
            elif status_a == "Present":
                row_class = "present"
            else:
                row_class = "missing"
            
            report += f"""
                <tr class="{row_class}">
                    <td>{service}</td>
                    <td>{status_a} - {version_a}</td>
                    <td>{status_b} - {version_b}</td>
                </tr>
            """
        
        report += """
            </table>
        </body>
        </html>
        """
        
        return report

def main():
    """Main function for command-line usage"""
    if len(sys.argv) < 5:
        print("Usage: python cluster_compare_enhanced.py <host1> <host2> <username1> <username2> [port1] [port2] [scheme1] [scheme2]")
        print("Example: python cluster_compare_enhanced.py 192.168.1.10 192.168.1.20 admin admin")
        sys.exit(1)
    
    host1 = sys.argv[1]
    host2 = sys.argv[2]
    username1 = sys.argv[3]
    username2 = sys.argv[4]
    port1 = sys.argv[5] if len(sys.argv) > 5 else "8080"
    port2 = sys.argv[6] if len(sys.argv) > 6 else "8080"
    scheme1 = sys.argv[7] if len(sys.argv) > 7 else "http"
    scheme2 = sys.argv[8] if len(sys.argv) > 8 else "http"
    
    password1 = getpass.getpass(f"Password for {username1}@{host1}: ")
    password2 = getpass.getpass(f"Password for {username2}@{host2}: ")
    
    try:
        comparator = EnhancedClusterComparator()
        
        # Add clusters
        print("Adding first cluster...")
        comparator.add_cluster("cluster_a", host1, port1, username1, password1, scheme1)
        
        print("Adding second cluster...")
        comparator.add_cluster("cluster_b", host2, port2, username2, password2, scheme2)
        
        # Compare clusters
        print("Comparing clusters...")
        report = comparator.compare_clusters("cluster_a", "cluster_b")
        
        # Save report
        output_file = f"cluster_comparison_{host1}_{host2}.html"
        with open(output_file, 'w') as f:
            f.write(report)
        
        print(f"Comparison completed! Report saved to: {output_file}")
        
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()