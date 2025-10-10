using System.Buffers.Binary;
using System.Text;
using UdpListener;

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
            
            await handler.HandlePackageAsync(package, session, cancellationToken);
            
            Console.WriteLine($"Received package from {session.EndPoint}: {Encoding.UTF8.GetString(package)}");
            
            await session.SendAsync(package, cancellationToken);
        }
    }
}

public enum PackageType : byte
{
    Handshake = 0,
    Ack = 1,
    UnAck = 2,
    DataHeader = 3,
    DataFrame = 4
}

public interface ITypedPackage
{
    public static abstract PackageType Type { get; }
}

public abstract record Package(int Id, int Length);

public interface IWriteablePackage
{
    public int ToBytes(Span<byte> buffer);
}

public interface IReadablePackage<out T> where T : Package, ITypedPackage
{
    public static abstract T ReadPackage(ReadOnlyMemory<byte> buffer);
}

public sealed record AckPackage(int Id): Package(Id, sizeof(PackageType) + sizeof(int)), ITypedPackage, IWriteablePackage, IReadablePackage<AckPackage>
{
    public static PackageType Type => PackageType.Ack;
    public int ToBytes(Span<byte> buffer)
    {
        if (buffer.Length < Length)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        buffer[0] = (byte)Type;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(1, 4), Id);
        return Length;
    }

    public static AckPackage ReadPackage(ReadOnlyMemory<byte> buffer)
    {
        if (buffer.Length < 5)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        var span = buffer.Span;
        
        var id = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(1, 4));
        return new AckPackage(id);
    }
}


public sealed record HandshakePackage(int Id): Package(Id, sizeof(PackageType) + sizeof(int)), ITypedPackage, IWriteablePackage, IReadablePackage<HandshakePackage>
{
    public static PackageType Type => PackageType.Handshake;
    public int ToBytes(Span<byte> buffer)
    {
        if (buffer.Length < Length)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        buffer[0] = (byte)Type;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(1, 4), Id);
        return Length;
    }

    public static HandshakePackage ReadPackage(ReadOnlyMemory<byte> buffer)
    {
        if (buffer.Length < 5)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        var span = buffer.Span;
        
        var id = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(1, 4));
        return new HandshakePackage(id);
    }
}

public sealed record UnAckPackage(int Id, ReadOnlyMemory<int> LostIds)
    : Package(Id, sizeof(PackageType) + sizeof(int) + LostIds.Length * sizeof(int)), ITypedPackage, IWriteablePackage, IReadablePackage<UnAckPackage>
{
    public static PackageType Type => PackageType.UnAck;
    
    public int ToBytes(Span<byte> buffer)
    {
        if (buffer.Length < Length)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        buffer[0] = (byte)Type;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(1, 4), Id);
        for (var i = 0; i < LostIds.Length; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(5 + i * 4, 4), LostIds.Span[i]);
        }

        return Length;
    }
    
    public static UnAckPackage ReadPackage(ReadOnlyMemory<byte> buffer)
    {
        if (buffer.Length < 5)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        var span = buffer.Span;
        
        var id = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(1, 4));
        var length = (buffer.Length - 5) / 4;
        var lostIds = new int[length];
        for (var i = 0; i < length; i++)
        {
            lostIds[i] = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(5 + i * 4, 4));
        }
        return new UnAckPackage(id, lostIds);
    }
}

public sealed record DataHeaderPackage(int Id, int DataLength)
    : Package(Id, sizeof(PackageType) + sizeof(int) + sizeof(int)), ITypedPackage,IWriteablePackage, IReadablePackage<DataHeaderPackage>
{
    public static PackageType Type => PackageType.DataHeader;
    public int ToBytes(Span<byte> buffer)
    {
        if (buffer.Length < Length)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        buffer[0] = (byte)Type;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(1, 4), Id);
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(5, 4), DataLength);
        return Length;
    }

    public static DataHeaderPackage ReadPackage(ReadOnlyMemory<byte> buffer)
    {
        if (buffer.Length < 9)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        var span = buffer.Span;

        var id = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(1, 4));
        var dataLength = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(5, 4));
        return new DataHeaderPackage(id, dataLength);
    }
}

public sealed record DataFramePackage(int Id, ReadOnlyMemory<byte> Data)
    : Package(Id, sizeof(PackageType) + sizeof(int) + Data.Length), ITypedPackage, IWriteablePackage, IReadablePackage<DataFramePackage>
{
    public static PackageType Type => PackageType.DataFrame;
    public int ToBytes(Span<byte> buffer)
    {
        if (buffer.Length < Length)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        buffer[0] = (byte)Type;
        BinaryPrimitives.WriteInt32LittleEndian(buffer.Slice(1, 4), Id);
        Data.Span.CopyTo(buffer.Slice(5, Data.Length));
        return Length;
    }

    public static DataFramePackage ReadPackage(ReadOnlyMemory<byte> buffer)
    {
        if (buffer.Length < 5)
            throw new ArgumentException("Buffer too small", nameof(buffer));
        
        var span = buffer.Span;
        
        var id = BinaryPrimitives.ReadInt32LittleEndian(span.Slice(1, 4));
        var data = buffer[5..];
        return new DataFramePackage(id, data);
    }
}

public static class PackageRw
{
    public static T ReadPackage<T>(ReadOnlyMemory<byte> buffer) where T : Package, ITypedPackage, IReadablePackage<T>
    {
        return T.ReadPackage(buffer);
    }
}

public sealed class PackageHandlerAdapter<T>(IPackageHandler<T> innerHandler) : IPackageHandler
    where T : Package, ITypedPackage, IReadablePackage<T>
{
    public async Task HandlePackageAsync(ReadOnlyMemory<byte> buffer, UdpSession session, CancellationToken cancellationToken)
    {
        var package = PackageRw.ReadPackage<T>(buffer);
        await innerHandler.HandlePackageAsync(package, session, cancellationToken);
    }
}

public interface IPackageHandler<in T> where T : Package, ITypedPackage, IReadablePackage<T>
{
    public Task HandlePackageAsync(T package, UdpSession session, CancellationToken cancellationToken);
}

public interface IPackageHandler
{
    public Task HandlePackageAsync(ReadOnlyMemory<byte> buffer, UdpSession session,
        CancellationToken cancellationToken);
}

public sealed class HandshakePackageHandler: IPackageHandler<HandshakePackage>
{
    public async Task HandlePackageAsync(HandshakePackage package, UdpSession session, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Received handshake from {session.EndPoint} with id {package.Id}");
        
        var handshakeResponse = new HandshakePackage(package.Id + 1);
        var buffer = new byte[handshakeResponse.Length];
        handshakeResponse.ToBytes(buffer);
        await session.SendAsync(buffer, cancellationToken);
    }
}
