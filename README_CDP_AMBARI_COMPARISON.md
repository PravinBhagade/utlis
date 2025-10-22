# Enhanced Cluster Comparison Tool

## Overview

This enhanced version of the cluster comparison script supports comparing clusters across different platforms:
- **Ambari to Ambari** (original functionality)
- **CDP to CDP** (new functionality)
- **CDP to Ambari** (cross-platform comparison)

## Features

### Cross-Platform Support
- **Automatic Detection**: Automatically detects whether a cluster is running Ambari or CDP
- **Service Mapping**: Maps service names between platforms for meaningful comparison
- **Unified Interface**: Single script handles both cluster types
- **Configuration Comparison**: Compares service configurations across platforms

### Service Mapping
The script includes intelligent service name mapping between Ambari and CDP:

| Ambari Service | CDP Service |
|----------------|-------------|
| HDFS | HDFS |
| YARN | YARN |
| MAPREDUCE2 | MAPREDUCE |
| HBASE | HBASE |
| HIVE | HIVE |
| SPARK | SPARK |
| ZOOKEEPER | ZOOKEEPER |
| KAFKA | KAFKA |
| RANGER | RANGER |
| ATLAS | ATLAS |
| SOLR | SOLR |
| KNOX | KNOX |
| AMBARI_METRICS | CLOUDERA_MANAGER_MONITORING |
| TEZ | TEZ |
| PIG | PIG |
| SQOOP | SQOOP |
| FLUME | FLUME |
| OOZIE | OOZIE |
| HUE | HUE |
| LIVY | LIVY |

## Usage

### Basic Usage
```bash
python cluster_compare_enhanced.py <host1> <host2> <username1> <username2>
```

### Advanced Usage
```bash
python cluster_compare_enhanced.py <host1> <host2> <username1> <username2> [port1] [port2] [scheme1] [scheme2]
```

### Parameters
- `host1`, `host2`: IP addresses or hostnames of the cluster management servers
- `username1`, `username2`: Usernames for authentication
- `port1`, `port2`: Port numbers (default: 8080)
- `scheme1`, `scheme2`: HTTP scheme - http or https (default: http)

### Examples

#### Compare two Ambari clusters:
```bash
python cluster_compare_enhanced.py 192.168.1.10 192.168.1.20 admin admin
```

#### Compare CDP and Ambari clusters:
```bash
python cluster_compare_enhanced.py cdp-cluster.company.com ambari-cluster.company.com admin admin 9443 8080 https http
```

#### Compare two CDP clusters:
```bash
python cluster_compare_enhanced.py cdp1.company.com cdp2.company.com admin admin 9443 9443 https https
```

## Requirements

### Python Dependencies
```bash
pip install requests
```

### Network Access
- Access to both cluster management servers
- Appropriate firewall rules for API endpoints
- Valid credentials for both clusters

### CDP-Specific Requirements
- CDP Management Console access
- API endpoints enabled
- Appropriate permissions for service and configuration access

## Output

The script generates an HTML report containing:

1. **Service Comparison Table**
   - Services present in each cluster
   - Service versions
   - Installation status differences

2. **Configuration Comparison**
   - Service-specific configuration differences
   - Property-by-property comparison
   - Highlighted differences

3. **Visual Indicators**
   - Green: Services/configurations present in both clusters
   - Yellow: Differences between clusters
   - Red: Missing services/configurations

## Architecture

### Key Components

1. **ClusterDetector**: Automatically detects cluster type (Ambari vs CDP)
2. **ServiceMapper**: Maps service names between platforms
3. **AmbariClusterManager**: Handles Ambari-specific operations
4. **CDPClusterManager**: Handles CDP-specific operations
5. **EnhancedClusterComparator**: Main comparison logic

### API Endpoints

#### Ambari
- Service discovery: `/api/v1/clusters/{cluster}/services`
- Configuration: `/api/v1/clusters/{cluster}/configurations/service_config_versions`

#### CDP
- Service discovery: `/api/v1/environments/{env}/services`
- Configuration: `/api/v1/environments/{env}/services/{service}/configurations`

## Customization

### Adding New Service Mappings
Edit the `ServiceMapper` class to add new service mappings:

```python
AMBARI_TO_CDP_MAP = {
    'YOUR_AMBARI_SERVICE': 'YOUR_CDP_SERVICE',
    # ... existing mappings
}
```

### Custom CDP API Endpoints
Modify the `CDPClusterManager` class to support your specific CDP setup:

```python
def get_services(self, cluster_name):
    # Add your CDP-specific API calls here
    pass
```

### Custom Configuration Processing
Extend the configuration processing logic for specific services:

```python
def process_service_config(self, service, config_data):
    # Add custom processing logic here
    pass
```

## Troubleshooting

### Common Issues

1. **Authentication Failures**
   - Verify credentials for both clusters
   - Check if accounts have appropriate permissions

2. **API Endpoint Issues**
   - Verify cluster management server addresses
   - Check port numbers and protocols (http/https)
   - Ensure API endpoints are accessible

3. **Service Detection Issues**
   - Check if services are properly installed
   - Verify service names match expected patterns

4. **Configuration Access Issues**
   - Ensure user has configuration read permissions
   - Check if configuration APIs are enabled

### Debug Mode
Enable debug output by modifying the script:

```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

## Limitations

1. **CDP API Variations**: CDP APIs can vary significantly between versions and deployments
2. **Service Mapping**: Some services may not have direct equivalents between platforms
3. **Configuration Structure**: Configuration hierarchies may differ between platforms
4. **Authentication**: Different authentication mechanisms may require additional setup

## Future Enhancements

1. **Additional Platform Support**: Support for other cluster management platforms
2. **Advanced Configuration Analysis**: Deeper configuration analysis and recommendations
3. **Automated Migration Planning**: Generate migration plans based on differences
4. **Performance Metrics**: Include performance and resource usage comparisons
5. **Security Analysis**: Compare security configurations and policies

## Contributing

To contribute to this tool:

1. Fork the repository
2. Create a feature branch
3. Add your enhancements
4. Test with different cluster configurations
5. Submit a pull request

## Support

For issues and questions:
1. Check the troubleshooting section
2. Review the API documentation for your specific cluster versions
3. Test with simple cluster configurations first
4. Enable debug mode for detailed error information