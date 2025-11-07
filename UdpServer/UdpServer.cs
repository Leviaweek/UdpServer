using System.Text;
using UdpListener;
using UdpServer.Packages;
using UdpServer.Packages.Handshake;

namespace UdpServer;

public sealed class UdpServer
{
    private readonly Dictionary<PackageType, IPackageHandler> _handlers = new();
    private readonly int _port;
    public UdpServer(int port)
    {
        _port = port;
        _handlers[PackageType.Handshake] =
            new PackageHandlerAdapter<HandshakePackage>(new HandshakePackageHandler());
    }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        using var listener = new UdpListener.UdpListener(_port);
        listener.Start(cancellationToken);
        Console.WriteLine($"UDP server listening on port {_port}");

        while (!cancellationToken.IsCancellationRequested)
        {
            var client = await listener.AcceptUdpSessionAsync(cancellationToken);
            _ = HandleClientAsync(client, cancellationToken);
        }
    }

    private async Task HandleClientAsync(UdpSession session, CancellationToken cancellationToken)
    {
        var context = new UdpSessionContext(session);
        while (!cancellationToken.IsCancellationRequested)
        {
            var package = await session.ReceiveAsync(cancellationToken);
            
            if (package.Length == 0)
                continue;
            
            var packageType = (PackageType)package[0];

            if (!_handlers.TryGetValue(packageType, out var handler))
            {
                continue;
            }
            
            await handler.HandlePackageAsync(package, context, cancellationToken);
            
            Console.WriteLine($"Received package from {session.EndPoint}: {Encoding.UTF8.GetString(package)}");
            
            await session.SendAsync(package, cancellationToken);
        }
    }
}

public interface IPackageHandler
{
    public Task HandlePackageAsync(ReadOnlyMemory<byte> buffer, UdpSessionContext context,
        CancellationToken cancellationToken);
}

public sealed class UdpSessionContext
{
    public UdpSessionContext(UdpSession session)
    {
        Session = session;
    }
    public UdpSession Session { get; }

    public Package? LastReceivedPackage { get; set; }
    public IWriteablePackage? LastSentPackage { get; set; }
}