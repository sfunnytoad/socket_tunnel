# NetBridge - TCP/UDP Encrypting Tunnel Service

A high-performance, encrypted tunnel service that supports both TCP and UDP protocols with multiplexed channel management and per-channel timeout handling.

## 🚀 Features

- **Dual Protocol Support**: Both TCP and UDP tunneling
- **AES-256 Encryption**: CBC mode with manual chaining and padding
- **Multiplexed Channels**: Multiple connections per broker
- **Per-Channel Timeouts**: Automatic cleanup of idle channels
- **Broker-Server-Client Architecture**: Scalable distributed design
- **Periodic Keep-Alive**: Hello messages to maintain connections
- **Comprehensive Testing**: End-to-end data integrity verification

## 🏗️ Architecture

### Core Components

- **BridgeLib**: Core library with encryption and networking logic
- **BridgeService**: Windows service wrapper
- **BrokerService**: TCP/UDP broker service
- **ServerService**: TCP/UDP proxied server service
- **TestRunner**: Comprehensive test suite

### Protocol Support

#### TCP Mode
- **TcpBroker**: Listens for client/server connections, multiplexes data
- **TcpProxiedServer**: Connects to broker, creates per-channel upstream connections
- **Client**: Connects to broker, listens for downstream connections

#### UDP Mode  
- **UdpBroker**: Manages UDP client/server connections with O(1) endpoint lookup
- **UdpProxiedServer**: Connects to broker, creates per-channel upstream sockets
- **UdpServer**: Used as client component, listens for downstream connections

## 🔧 Configuration

### Config.cs Properties
```csharp
public class Config
{
    public string? passphrase;           // Encryption passphrase
    public int listeningPort;           // Port to listen on
    public string? remoteHost;           // Remote host to connect to
    public int remotePort;              // Remote port to connect to
    public bool isEncryptor;            // Encryption mode flag
    public int mtu;                     // Maximum transmission unit
    public int channelExpiryTimeout;    // Channel timeout in milliseconds
    public string? protocol;             // "TCP" or "UDP"
    public string? mode;                 // Service mode
    public string? brokerHost;           // Broker host address
    public int brokerPort;              // Broker port
}
```

## 🔐 Encryption

### EncryptorCBC
- AES-256 encryption in CBC mode
- Manual CBC chaining implementation
- Length prepending (4 bytes)
- IV generation (16 bytes)
- PKCS7 padding

### DecryptorCBC
- Reverses EncryptorCBC operations
- Reads length header
- Removes padding and chaining
- Validates data integrity

## 🧪 Testing

### DataTransportTest
Comprehensive end-to-end test suite that verifies:
- Bidirectional data flow (Downstream ↔ Upstream)
- Encryption/decryption integrity
- Multiplexed channel functionality
- Per-channel timeout behavior
- Both TCP and UDP protocols

### Test Execution
```bash
cd TestRunner
dotnet run
```

### Test Results
- ✅ TCP data transport verification
- ✅ UDP data transport verification  
- ✅ Encryption/decryption validation
- ✅ Channel multiplexing tests
- ✅ Timeout mechanism verification

## 🚀 Quick Start

### Build the Solution
```bash
dotnet build NetBridge.sln
```

### Run Tests
```bash
cd TestRunner
dotnet run
```

### Deploy Services
```bash
# Broker Service
cd BrokerService
dotnet run

# Server Service  
cd ServerService
dotnet run

# Bridge Service
cd BridgeService
dotnet run
```

## 📊 Performance Features

- **O(1) Endpoint Lookup**: Dictionary-based client endpoint management
- **Per-Channel Timeouts**: Individual timeout management per channel
- **Background Tasks**: Non-blocking async operations
- **Resource Management**: Proper disposal patterns
- **Connection Pooling**: Efficient socket reuse

## 🔄 Data Flow

### Downstream → Upstream
1. Downstream sends data to Client
2. Client encrypts and forwards to Broker
3. Broker multiplexes to Server
4. Server decrypts and creates upstream connection
5. Data sent to Upstream

### Upstream → Downstream  
1. Upstream sends data to Server
2. Server encrypts and forwards to Broker
3. Broker demultiplexes to Client
4. Client decrypts and forwards to Downstream

## 🛠️ Development

### Key Classes
- `MultiplexedChannel`: Channel management with timeout support
- `MultiplexedMessage`: Data structure for broker communication
- `MessageTransform`: Encryption/decryption interface
- `EncryptorCBC`/`DecryptorCBC`: Encryption implementations

### Architecture Patterns
- **Proxied Server Pattern**: Server creates connections to upstream
- **Multiplexed Broker Pattern**: Single broker handles multiple channels
- **Per-Channel Timeout Pattern**: Individual timeout management
- **Periodic Keep-Alive Pattern**: Hello messages for connection maintenance

## 📝 License

This project is licensed under the MIT License.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Run the test suite
5. Submit a pull request

## 🐛 Issues

Report issues and feature requests through the GitHub issue tracker.

---

**NetBridge** - Secure, scalable, and reliable encrypted tunneling for modern applications.
