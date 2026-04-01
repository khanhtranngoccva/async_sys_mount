/// A thin wrapper around [`sys_mount`] to provide async support using [`tokio`] and [`async_scoped`].
use std::{io, path::Path};
// Reexports of all types from sys_mount
pub use sys_mount::*;

/// Async trait for unmounting a mount object. Other mount wrappers may implement this trait to support async implementations.
/// These wrappers will also need to implement the normal [`Unmount`] trait first to allow unmounting on [`Drop`]. Implementations can be created by using a [`tokio::runtime::Runtime`] instance and calling [`tokio::runtime::Runtime::block_on`] on that runtime.
#[async_trait::async_trait]
pub trait AsyncUnmount: Unmount {
    async fn async_unmount(&self, flags: UnmountFlags) -> io::Result<()>;
}

#[async_trait::async_trait]
impl AsyncUnmount for Mount {
    async fn async_unmount(&self, flags: UnmountFlags) -> io::Result<()> {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| self.unmount(flags));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        future??;
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait AsyncMountExt {
    async fn async_new(
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
    ) -> io::Result<Self>
    where
        Self: Sized;

    async fn async_set_propgataion_type(
        &mut self,
        propagation_type: PropagationType,
    ) -> io::Result<()>;
}

#[async_trait::async_trait]
impl AsyncMountExt for Mount {
    async fn async_new(
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
    ) -> io::Result<Self>
    where
        Self: Sized,
    {
        let source = source.as_ref();
        let target = target.as_ref();
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| Mount::new(source, target));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        let mount = future??;
        Ok(mount)
    }

    async fn async_set_propgataion_type(
        &mut self,
        propagation_type: PropagationType,
    ) -> io::Result<()> {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| self.set_propagation_type(propagation_type));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        future??;
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait AsyncMountsExt {
    async fn async_unmount(&mut self, lazy: bool) -> io::Result<()>;
}

#[async_trait::async_trait]
impl AsyncMountsExt for Mounts {
    async fn async_unmount(&mut self, lazy: bool) -> io::Result<()> {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| self.unmount(lazy));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        future??;
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait AsyncMountBuilderExt {
    async fn async_mount(
        self,
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
    ) -> io::Result<Mount>
    where
        Self: Sized;

    async fn async_mount_autodrop(
        self,
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
        unmount_flags: UnmountFlags,
    ) -> io::Result<UnmountDrop<Mount>>
    where
        Self: Sized;
}

#[async_trait::async_trait]
impl AsyncMountBuilderExt for MountBuilder<'_> {
    async fn async_mount(
        self,
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
    ) -> io::Result<Mount> {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| self.mount(source, target));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        let mount = future??;
        Ok(mount)
    }

    async fn async_mount_autodrop(
        self,
        source: impl AsRef<Path> + Send,
        target: impl AsRef<Path> + Send,
        unmount_flags: UnmountFlags,
    ) -> io::Result<UnmountDrop<Mount>> {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| self.mount_autodrop(source, target, unmount_flags));
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        let mount = future??;
        Ok(mount)
    }
}

#[async_trait::async_trait]
pub trait AsyncSupportedFilesystemsExt {
    async fn async_new(&self) -> io::Result<Self>
    where
        Self: Sized;
}

#[async_trait::async_trait]
impl AsyncSupportedFilesystemsExt for SupportedFilesystems {
    async fn async_new(&self) -> io::Result<Self>
    where
        Self: Sized,
    {
        let (_, mut futures) = unsafe {
            async_scoped::TokioScope::scope_and_collect(|scope| {
                scope.spawn_blocking(|| SupportedFilesystems::new());
            })
            .await
        };
        let future = futures.pop().expect("no future returned");
        let supported_filesystems = future??;
        Ok(supported_filesystems)
    }
}

pub async fn async_unmount<P: AsRef<Path> + Send>(path: P, flags: UnmountFlags) -> io::Result<()> {
    let (_, mut futures) = unsafe {
        async_scoped::TokioScope::scope_and_collect(|scope| {
            scope.spawn_blocking(|| unmount(path, flags));
        })
    }
    .await;
    let future = futures.pop().expect("no future returned");
    future??;
    Ok(())
}

pub async fn async_scoped_mount<T, S: AsyncFnOnce() -> T>(
    source: &Path,
    mount_at: &Path,
    scope: S,
) -> Result<T, ScopedMountError> {
    let supported = SupportedFilesystems::new().map_err(ScopedMountError::Supported)?;

    Mount::builder()
        .fstype(&supported)
        .async_mount(source, mount_at)
        .await
        .map_err(ScopedMountError::Mount)?;

    let result = scope().await;

    if let Err(why) = async_unmount(mount_at, UnmountFlags::empty()).await {
        tracing::warn!("{}: failed to unmount: {}", mount_at.display(), why);
    }

    Ok(result)
}

pub async fn async_swapoff<P: AsRef<Path> + Send>(path: P) -> io::Result<()> {
    let (_, mut futures) = unsafe {
        async_scoped::TokioScope::scope_and_collect(|scope| {
            scope.spawn_blocking(|| swapoff(path));
        })
        .await
    };
    let future = futures.pop().expect("no future returned");
    future??;
    Ok(())
}
