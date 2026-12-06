package relay.delivery;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import relay.RelaySettings;
import org.springframework.stereotype.Component;

@Component
public class TargetPolicy {
    private final boolean allowPrivate;

    public TargetPolicy(RelaySettings settings) {
        allowPrivate = settings.allowPrivateHttp();
    }

    public URI validate(String url) {
        URI uri = URI.create(url);
        String host = uri.getHost();
        boolean allowedScheme = "https".equalsIgnoreCase(uri.getScheme())
                || (allowPrivate && "http".equalsIgnoreCase(uri.getScheme()));
        if (!allowedScheme || host == null || uri.getUserInfo() != null || uri.getFragment() != null
                || uri.getPort() == 0 || uri.getPort() > 65535 || host.contains("%")) {
            throw new IllegalArgumentException("Invalid webhook URL");
        }
        if (!allowPrivate && (host.startsWith("[") || host.matches("[0-9.]+"))) {
            try {
                resolve(host);
            } catch (UnknownHostException e) {
                throw new IllegalArgumentException("Webhook address must be public", e);
            }
        }
        return uri;
    }

    InetAddress[] resolve(String host) throws UnknownHostException {
        InetAddress[] addresses = InetAddress.getAllByName(host);
        if (!allowPrivate) {
            for (InetAddress address : addresses) {
                if (!publicAddress(address)) {
                    throw new UnknownHostException("Non-public webhook address");
                }
            }
        }
        return addresses;
    }

    private static boolean publicAddress(InetAddress address) {
        byte[] bytes = address.getAddress();
        int a = Byte.toUnsignedInt(bytes[0]);
        int b = Byte.toUnsignedInt(bytes[1]);
        int c = Byte.toUnsignedInt(bytes[2]);
        if (address instanceof Inet4Address) {
            return a != 0 && a != 10 && a != 127 && a < 224
                    && !(a == 100 && b >= 64 && b <= 127) && !(a == 169 && b == 254)
                    && !(a == 172 && b >= 16 && b <= 31) && !(a == 192 && b == 168)
                    && !(a == 192 && b == 0 && (c == 0 || c == 2)) && !(a == 192 && b == 88 && c == 99)
                    && !(a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                    && !(a == 203 && b == 0 && c == 113);
        }
        return (a & 0xe0) == 0x20 && !(a == 0x20 && b == 2)
                && !(a == 0x20 && b == 1 && (c < 2 || (c == 0x0d && bytes[3] == (byte) 0xb8)))
                && !(a == 0x3f && b == 0xff);
    }
}
