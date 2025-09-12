namespace BridgeLib
{
    public class Config
    {
        public string? passphrase { get; set; }
        public int listeningPort { get; set; }
        public string? remoteHost { get; set; }
        public int remotePort { get; set; }
        public bool isEncryptor { get; set; }
        public int mtu { get; set; } = 2048;
        public int channelExpiryTimeout { get; set; } = 60000;
    }
}
