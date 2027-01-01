use super::*;

/// InMemory allocates a fresh numeric ETag for each commit, including copies and renames.
/// Only GET and HEAD expose that sequence as a version. All LIST variants omit it.
#[derive(Debug, Default)]
pub(super) struct VersionedMemory(InMemory);

impl VersionedMemory {
    pub(super) async fn start_upload(
        &self,
        path: &Path,
        options: PutMultipartOptions,
        cancel_write: Option<Arc<Mutex<CancelWriteProgress>>>,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(VersionedUpload {
            inner: self.0.put_multipart_opts(path, options).await?,
            cancel_write,
        }))
    }

    fn version(tag: Option<&str>) -> String {
        let seq = tag.expect("InMemory ETag").trim_matches('"');
        format!("v{seq}")
    }

    // InMemory splits conditions on every comma. Translate our generated tags
    // at its boundary so that the reference uses its native numeric conditions.
    fn expose(tag: &mut Option<String>) {
        if let Some(raw) = tag {
            let seq = raw.trim_matches('"').parse::<usize>().unwrap();
            if seq % 5 == 3 {
                *raw = format!("W/{raw}");
            } else if seq.is_multiple_of(2) {
                *raw = format!("\"v1,{seq}\"");
            }
        }
    }

    fn set_timestamp(meta: &mut ObjectMeta) {
        let seq = meta
            .e_tag
            .as_ref()
            .unwrap()
            .trim_matches('"')
            .parse::<u64>()
            .unwrap();
        meta.last_modified = (std::time::UNIX_EPOCH
            + Duration::from_millis((seq / 3) * 5500 + (seq % 3) * 250))
        .into();
    }

    fn expose_meta(meta: &mut ObjectMeta) {
        Self::set_timestamp(meta);
        Self::expose(&mut meta.e_tag);
    }

    fn native(tag: &mut Option<String>) {
        if let Some(raw) = tag {
            *raw = raw.replace("\"v1,", "\"");
        }
    }

    pub(super) fn committed(mut result: PutResult) -> PutResult {
        result.version = Some(Self::version(result.e_tag.as_deref()));
        Self::expose(&mut result.e_tag);
        result
    }
}

impl fmt::Display for VersionedMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[async_trait]
impl ObjectStore for VersionedMemory {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        mut options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let PutMode::Update(update) = &mut options.mode {
            Self::native(&mut update.e_tag);
        }
        self.0
            .put_opts(path, data, options)
            .await
            .map(Self::committed)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.start_upload(path, options, None).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let mut options = options;
        Self::native(&mut options.if_match);
        if let Some(tags) = &mut options.if_none_match {
            *tags = tags.replace("W/", "");
        }
        Self::native(&mut options.if_none_match);
        if options.if_modified_since.is_some() || options.if_unmodified_since.is_some() {
            let mut meta = self.0.head(path).await?;
            Self::set_timestamp(&mut meta);
            options.check_preconditions(&meta)?;
            options.if_modified_since = None;
            options.if_unmodified_since = None;
        }
        let mut result = self.0.get_opts(path, options).await?;
        result.meta.version = Some(Self::version(result.meta.e_tag.as_deref()));
        Self::expose_meta(&mut result.meta);
        Ok(result)
    }

    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.0.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.0.delete_stream(paths)
    }

    // InMemory never sets version. The default list_with_offset filters this stream.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0
            .list(prefix)
            .map_ok(|mut meta| {
                Self::expose_meta(&mut meta);
                meta
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut result = self.0.list_with_delimiter(prefix).await?;
        for meta in &mut result.objects {
            Self::expose_meta(meta);
        }
        Ok(result)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}
