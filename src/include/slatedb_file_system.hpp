#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "slatedb_config_utils.hpp"
#include "slatedb_fs.h"

#include <memory>

namespace duckdb {

struct SlateDBFsDeleter {
	void operator()(slatedb_fs *ptr) const;
};

//! DuckDB filesystem adapter over the Rust SlateDB crate.
class SlateDBFileSystem : public FileSystem {
public:
	SlateDBFileSystem();
	static unique_ptr<SlateDBFileSystem> CreateInMemory();
	static unique_ptr<SlateDBFileSystem> CreateLocal(const string &root);

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                optional_ptr<FileOpener> opener = nullptr) override;
	void Read(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override;
	int64_t Read(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override;
	int64_t GetFileSize(FileHandle &handle) override;
	void Truncate(FileHandle &handle, int64_t new_size) override;
	void FileSync(FileHandle &handle) override;
	void Seek(FileHandle &handle, idx_t location) override;
	idx_t SeekPosition(FileHandle &handle) override;
	bool CanSeek() override;
	bool OnDiskFile(FileHandle &handle) override;

	void MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener = nullptr) override;
	void RemoveFile(const string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	vector<OpenFileInfo> Glob(const string &path, FileOpener *opener = nullptr) override;
	bool FileExists(const string &filename, optional_ptr<FileOpener> opener = nullptr) override;
	bool DirectoryExists(const string &directory, optional_ptr<FileOpener> opener = nullptr) override;
	bool ListFiles(const string &directory, const std::function<void(const string &, bool)> &callback,
	               FileOpener *opener = nullptr) override;

	bool CanHandleFile(const string &fpath) override;
	string PathSeparator(const string &path) override;
	string CanonicalizePath(const string &path, optional_ptr<FileOpener> opener = nullptr) override;
	std::string GetName() const override;
	bool TryGetCacheStats(slatedb_cache_stats &stats);
	bool TryGetIoStats(slatedb_io_stats &stats);

private:
	struct InitializationConfig {
		string backend;
		string local_root;
		S3InitializationConfig s3;
		CacheInitializationConfig cache;
		RuntimeInitializationConfig runtime;
		//! Whether readers hold a SlateDB checkpoint instead of following the latest manifest.
		bool reader_checkpoint = true;
	};

	void EnsureTemporaryFilesStayLocal(optional_ptr<FileOpener> opener);
	void Initialize(const InitializationConfig &config) DUCKDB_REQUIRES(initialization_lock);
	InitializationConfig ReadInitializationConfig(optional_ptr<FileOpener> opener);
	void FreezeSettingsSnapshot(optional_ptr<FileOpener> opener, const InitializationConfig &config);
	slatedb_fs *GetOrCreateFileSystem(optional_ptr<FileOpener> opener);

	annotated_mutex initialization_lock;
	unique_ptr<slatedb_fs, SlateDBFsDeleter> impl DUCKDB_GUARDED_BY(initialization_lock);
};

} // namespace duckdb
