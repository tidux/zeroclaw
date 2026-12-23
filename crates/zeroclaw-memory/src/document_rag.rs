//! Document RAG pipeline built on the memory system's hybrid search backend.
//!
//! `DocumentRag` wraps a `Memory` backend (typically `SqliteMemory` with an
//! embedding provider) and adds document-loading + retrieval orchestration.
//! It reuses the existing chunker, embedding, FTS5/vector search, and rerank
//! infrastructure — no new search code needed.

use crate::chunker;
use crate::rerank::RerankConfig;
use crate::traits::{Memory, MemoryCategory, MemoryEntry, StoreOptions};
use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;

/// A document RAG pipeline backed by a `Memory` store.
///
/// Documents are loaded from a directory, chunked via `chunker::chunk_markdown`,
/// and stored as memory entries with `namespace` set to the document's board tag
/// (inferred from the filename). Retrieval uses the backend's hybrid search
/// (BM25 + vector similarity) and optional reranking.
pub struct DocumentRag {
    memory: Arc<dyn Memory>,
    /// Max tokens per chunk when loading documents.
    chunk_size: usize,
    /// Rerank configuration applied after retrieval.
    rerank_config: RerankConfig,
}

impl DocumentRag {
    /// Create a new `DocumentRag` wrapping the given memory backend.
    pub fn new(memory: Arc<dyn Memory>) -> Self {
        Self {
            memory,
            chunk_size: 512,
            rerank_config: RerankConfig::disabled(10, 0.0),
        }
    }

    /// Set the max tokens per chunk (default: 512).
    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    /// Set the rerank configuration (default: disabled, limit 10).
    pub fn with_rerank_config(mut self, config: RerankConfig) -> Self {
        self.rerank_config = config;
        self
    }

    /// Load all `.md` and `.txt` files from `dir` into the memory backend.
    ///
    /// Each file is chunked via `chunker::chunk_markdown` and stored as a
    /// `MemoryCategory::Core` entry. The `namespace` is set to the board tag
    /// inferred from the filename (e.g. `nucleo-f401re.md` → namespace
    /// `"nucleo-f401re"`). Files named `generic.md` or in a `_generic/`
    /// subdirectory get namespace `"generic"`.
    ///
    /// Returns the number of chunks stored.
    pub async fn load_documents(&self, dir: &Path) -> anyhow::Result<usize> {
        let mut paths: Vec<std::path::PathBuf> = Vec::new();
        collect_md_txt_paths(dir, &mut paths);
        paths.sort();

        let mut count = 0;
        for path in paths {
            let content = std::fs::read_to_string(&path).unwrap_or_default();
            if content.trim().is_empty() {
                continue;
            }

            let board = infer_board_from_path(&path, dir);
            let namespace = board.as_deref().unwrap_or("generic");

            for chunk in chunker::chunk_markdown(&content, self.chunk_size) {
                let key = format!("{}:{}", namespace, chunk.index);
                self.memory
                    .store_with_options(
                        &key,
                        &chunk.content,
                        MemoryCategory::Core,
                        None,
                        StoreOptions::default().with_namespace(namespace.to_string()),
                    )
                    .await?;
                count += 1;
            }
        }

        Ok(count)
    }

    /// Retrieve chunks relevant to `query`, optionally scoped to specific boards.
    ///
    /// When `boards` is non-empty, searches each board's namespace via
    /// `recall_namespaced` and merges results. When `boards` is empty, searches
    /// all namespaces via `recall`. Results are then reranked using the
    /// configured `RerankConfig` (MMR, duplicate collapse, threshold, trim).
    ///
    /// Returns reranked `MemoryEntry` results.
    pub async fn retrieve(
        &self,
        query: &str,
        boards: &[String],
        limit: usize,
    ) -> anyhow::Result<Vec<MemoryEntry>> {
        let mut pool = Vec::new();

        if boards.is_empty() {
            // Search all namespaces
            let results = self
                .memory
                .recall(query, limit * 2, None, None, None)
                .await?;
            pool.extend(results);
        } else {
            // Search each board namespace
            for board in boards {
                let results = self
                    .memory
                    .recall_namespaced(board, query, limit, None, None, None)
                    .await?;
                pool.extend(results);
            }
        }

        // Rerank: blend scores, collapse duplicates, apply MMR, trim to limit
        let config = RerankConfig {
            final_limit: limit.max(1),
            ..self.rerank_config
        };
        Ok(crate::rerank::run(pool, &config, |_| true))
    }

    /// Format retrieved entries as LLM context string.
    pub fn format_context(&self, entries: &[MemoryEntry]) -> String {
        if entries.is_empty() {
            return String::new();
        }

        let mut ctx = String::from("[Document context]\n");
        for entry in entries {
            let board = entry.namespace.as_str();
            let _ = writeln!(
                ctx,
                "--- {} ({}) ---\n{}\n",
                entry.key, board, entry.content
            );
        }
        ctx
    }
}

/// Recursively collect `.md` and `.txt` file paths from a directory.
fn collect_md_txt_paths(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_md_txt_paths(&path, out);
        } else if path.is_file() {
            let ext = path.extension().and_then(|e| e.to_str());
            if ext == Some("md") || ext == Some("txt") {
                out.push(path);
            }
        }
    }
}

/// Infer board tag from file path. `nucleo-f401re.md` → Some("nucleo-f401re").
/// Returns `None` for `generic.md` or files in a `_generic/` subdirectory.
fn infer_board_from_path(path: &Path, base: &Path) -> Option<String> {
    let rel = path.strip_prefix(base).ok()?;
    let stem = path.file_stem()?.to_str()?;

    if stem == "generic" || stem.starts_with("generic_") {
        return None;
    }
    if rel.parent().and_then(|p| p.to_str()) == Some("_generic") {
        return None;
    }

    Some(stem.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infer_board_from_path_nucleo() {
        let base = std::path::Path::new("/base");
        let path = std::path::Path::new("/base/nucleo-f401re.md");
        assert_eq!(
            infer_board_from_path(path, base),
            Some("nucleo-f401re".into())
        );
    }

    #[test]
    fn infer_board_generic_none() {
        let base = std::path::Path::new("/base");
        let path = std::path::Path::new("/base/generic.md");
        assert_eq!(infer_board_from_path(path, base), None);
    }

    #[test]
    fn infer_board_generic_subdir_none() {
        let base = std::path::Path::new("/base");
        let path = std::path::Path::new("/base/_generic/something.md");
        assert_eq!(infer_board_from_path(path, base), None);
    }

    #[test]
    fn collect_md_txt_paths_finds_files() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path();
        std::fs::write(base.join("a.md"), "# A").unwrap();
        std::fs::write(base.join("b.txt"), "B").unwrap();
        std::fs::write(base.join("c.json"), "{}").unwrap();
        std::fs::create_dir_all(base.join("sub")).unwrap();
        std::fs::write(base.join("sub").join("d.md"), "# D").unwrap();

        let mut paths = Vec::new();
        collect_md_txt_paths(base, &mut paths);
        paths.sort();

        assert_eq!(paths.len(), 3);
        assert!(paths.iter().any(|p| p.ends_with("a.md")));
        assert!(paths.iter().any(|p| p.ends_with("b.txt")));
        assert!(paths.iter().any(|p| p.ends_with("d.md")));
    }

    #[tokio::test]
    async fn load_and_retrieve_end_to_end() {
        let tmp = tempfile::tempdir().unwrap();
        let docs_dir = tmp.path().join("datasheets");
        std::fs::create_dir_all(&docs_dir).unwrap();

        // Write a test board document
        std::fs::write(
            docs_dir.join("test-board.md"),
            "# Test Board\n\n## GPIO\n\nPin 13 is the red LED.\n\nPin 12 is the green LED.\n",
        )
        .unwrap();

        // Create a SqliteMemory with NoopEmbedding (keyword-only mode)
        let memory = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let memory: Arc<dyn Memory> = Arc::new(memory);

        let rag = DocumentRag::new(memory);

        // Load documents
        let count = rag.load_documents(&docs_dir).await.unwrap();
        assert!(count > 0, "should have loaded at least one chunk");

        // Retrieve for "red LED" scoped to the board
        let boards = vec!["test-board".to_string()];
        let results = rag.retrieve("red LED", &boards, 5).await.unwrap();
        assert!(!results.is_empty(), "should find results for 'red LED'");

        // The top result should mention the red LED
        let top = &results[0];
        assert!(
            top.content.to_lowercase().contains("red led"),
            "top result should mention red LED: {}",
            top.content
        );
        assert_eq!(top.namespace, "test-board");

        // Format as context
        let context = rag.format_context(&results);
        assert!(context.contains("[Document context]"));
        assert!(context.to_lowercase().contains("red led"));
    }

    #[tokio::test]
    async fn retrieve_unscoped_searches_all_namespaces() {
        let tmp = tempfile::tempdir().unwrap();
        let docs_dir = tmp.path().join("datasheets");
        std::fs::create_dir_all(&docs_dir).unwrap();

        std::fs::write(
            docs_dir.join("board-a.md"),
            "# Board A\n\nThe red LED is on pin 13.\n",
        )
        .unwrap();
        std::fs::write(
            docs_dir.join("board-b.md"),
            "# Board B\n\nThe blue LED is on pin 14.\n",
        )
        .unwrap();

        let memory = crate::sqlite::SqliteMemory::new("test", tmp.path()).unwrap();
        let memory: Arc<dyn Memory> = Arc::new(memory);
        let rag = DocumentRag::new(memory);

        rag.load_documents(&docs_dir).await.unwrap();

        // Unscoped search should find results from both boards
        let results = rag.retrieve("LED", &[], 10).await.unwrap();
        assert!(!results.is_empty());
        let namespaces: std::collections::HashSet<_> =
            results.iter().map(|e| e.namespace.clone()).collect();
        assert!(namespaces.contains("board-a"));
        assert!(namespaces.contains("board-b"));
    }
}
