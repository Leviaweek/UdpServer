using UdpListener;

namespace UdpServer.Packages;

public interface IPackageHandler<in T> where T : Package, ITypedPackage, IReadablePackage<T>
{
    public Task HandlePackageAsync(T package, UdpSessionContext context, CancellationToken cancellationToken);
    public void HandlePackage(T package, UdpSessionContext context);
}