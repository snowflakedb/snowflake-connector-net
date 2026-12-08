using System.Linq;
using Moq;
using Snowflake.Data.Client;
using Snowflake.Data.Configuration;
using Snowflake.Data.Core.Session;
using Snowflake.Data.Core.Tools;
using Snowflake.Data.Tests.Util;
using System.IO.Compression;

namespace Snowflake.Data.Tests.UnitTests;

using Xunit;
using Snowflake.Data.Core;
using Snowflake.Data.Core.FileTransfer;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Threading;
using System.IO;
using System.Text;
using System;
public class SFFileTransferAgentTest : IDisposable
{
    // Mock data for file metadata
    [ThreadStatic] private static string t_locationStage;
    private const string LocationId = "mock-id";
    private const string LocationTables = "tables";
    private const string LocationKey = "mock-key";
    private const string LocationPath = LocationTables + "/" + LocationKey + "/";
    private string _location;

    // Connection string for mock session
    private const string ConnectionStringMock = "user=user;password=password;account=account;";

    // File name for the mock file
    [ThreadStatic] private static string t_realSourceFilePath;

    // File size of the mock file
    private long _sourceFileSize;

    // Mock encryption material for the files
    private readonly List<PutGetEncryptionMaterial> _encryptionMaterial = new()
    {
        new PutGetEncryptionMaterial()
        {
            queryId = "MOCK/QUERY/ID/==",
            queryStageMasterKey = "MOCKQUERYSTAGEMASTERKE==",
            smkId = 9999
        }
    };

    // Mock response data properties
    [ThreadStatic] private static string t_localLocation;
    private List<string> _srcLocations;
    private const string AutoDetect = "auto_detect";
    private const int Parallel = 1;

    // Mock response data
    private PutGetResponseData _responseData;
    private SFFileTransferAgent _fileTransferAgent;
    private SFSession _session;
    private Mock<IEnvironmentFacade> _environmentFacade;

    // Mock PUT/GET queries
    private string _putQuery;
    private const string GetQuery = "GET @DB.SCHEMA.%MOCKTABLE file://;";

    // Mock file content
    private const string FileContent = "FTAFileContent";

    // Mock file paths
    private static readonly string s_filePathWithoutSpaces = Path.Combine("C:\\Users\\Test\\", "folder_without_space", "*.*");
    private static readonly string s_filePathWithSpaces = Path.Combine("C:\\Users\\Test\\", "folder with space", "*.*");

    public SFFileTransferAgentTest()
    {
        BeforeEachTest();
    }

    public void Dispose()
    {
        AfterEachTest();
    }

    private void BeforeEachTest()
    {
        // Base object's names on worker thread id
        var threadSuffix = Thread.CurrentThread.ManagedThreadId.ToString()?.Replace('#', '_');

        // Set values for thread variables
        t_realSourceFilePath = $"realSrcFilePath_{threadSuffix}.txt";
        t_localLocation = $"mockLocalLocation_{threadSuffix}";
        t_locationStage = $"mock-customer-stage_{threadSuffix}";

        // Set values for members that depend on thread variables
        _srcLocations = new List<string>()
        {
            t_realSourceFilePath
        };
        _putQuery = "PUT file://" + t_realSourceFilePath + " @DB.SCHEMA.%MOCKTABLE;";
        _location = Path.GetFullPath(t_locationStage + "/" + LocationId + "/" + LocationPath);

        _responseData = new PutGetResponseData()
        {
            autoCompress = false,
            encryptionMaterial = _encryptionMaterial,
            localLocation = t_localLocation,
            overwrite = false,
            parallel = Parallel,
            presignedUrl = null,
            presignedUrls = null,
            queryId = null,
            rowSet = null,
            rowType = null,
            sourceCompression = AutoDetect,
            sqlState = null,
            src_locations = _srcLocations,
            stageInfo = new PutGetStageInfo()
            {
                location = _location,
                locationType = SFRemoteStorageUtil.LOCAL_FS, // Use local storage for testing
                path = LocationPath,
                presignedUrl = null,
                stageCredentials = null
            },
            statementTypeId = 0,
            threshold = 20971520 // Server default threshold
        };

        _session = new SFSession(ConnectionStringMock, new SessionPropertiesContext());

        _environmentFacade = new Mock<IEnvironmentFacade>();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(true);
    }

    private void AfterEachTest()
    {
        // Delete stage directory recursively
        if (Directory.Exists(t_locationStage))
        {
            Directory.Delete(t_locationStage, true);
        }

        // Upload teardown
        // Delete mock files
        foreach (var location in _srcLocations)
        {
            File.Delete(location);
        }

        // Download teardown
        // Delete local directory recursively
        if (Directory.Exists(t_localLocation))
        {
            Directory.Delete(t_localLocation, true);
        }
    }

    private void UploadSetUpFile()
    {
        // Upload setup
        // Write mock file to upload
        File.WriteAllText(_srcLocations[0], FileContent);
        _sourceFileSize = new FileInfo(_srcLocations[0]).Length;

    }

    private static string GetResultValue(SFResultSet result, SFResultSet.PutGetResponseRowTypeInfo typeInfo)
    {
        return result.GetObjectInternal((int)typeInfo).ToString();
    }

    [SFFact]
    public void TestUploadUsingFilepath()
    {
        // Arrange
        UploadSetUpFile();

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        // Check the name of the source file and destination file are the same
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        // Check the file size of the source file and destination file are the same
        Assert.Equal(_sourceFileSize.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileSize));
        Assert.Equal(_sourceFileSize.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileSize));
    }

    [SFFact]
    public async Task TestUploadAsyncUsingFilepath()
    {
        // Arrange
        UploadSetUpFile();

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object);

        // Act
        await _fileTransferAgent.ExecuteAsync(CancellationToken.None).ConfigureAwait(false);
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        // Check the name of the source file and destination file are the same
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        // Check the file size of the source file and destination file are the same
        Assert.Equal(_sourceFileSize.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileSize));
        Assert.Equal(_sourceFileSize.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileSize));
    }

    [SFFact]
    public void TestUploadUsingMemoryStream()
    {
        // Arrange
        UploadSetUpFile();

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
    }

    [SFFact]
    public async Task TestUploadAsyncUsingMemoryStream()
    {
        // Arrange
        UploadSetUpFile();

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            _environmentFacade.Object
        );

        // Act
        await _fileTransferAgent.ExecuteAsync(CancellationToken.None).ConfigureAwait(false);
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
    }

    [SFFact]
    public void TestUploadWithGZIPCompression()
    {
        // Arrange
        UploadSetUpFile();

        // Compresses the file with GZIP by default
        _responseData.autoCompress = true;
        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        // Check the name of the destination file includes the gzip extension
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal(t_realSourceFilePath + ".gz", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        // Check the source file compression is none and the destination file compression is gzip
        Assert.Equal("none", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceCompressionType));
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));
    }

    [SFFact]
    public void TestUploadMemoryStreamWithGZIPCompression()
    {
        // Arrange
        UploadSetUpFile();

        _responseData.autoCompress = true;
        _responseData.command = CommandTypes.UPLOAD.ToString();
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt.gz", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        Assert.Equal("none", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceCompressionType));
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));
    }

    [SFFact]
    public void TestUploadMemoryStreamWithGZIPCompressionDisabledByEnvVar()
    {
        // Arrange
        UploadSetUpFile();

        _responseData.autoCompress = true;
        _responseData.command = CommandTypes.UPLOAD.ToString();
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        var mockEnv = new Mock<IEnvironmentFacade>();
        mockEnv.Setup(e => e.GetBool(EnvVars.PutDisableInMemoryCompress)).Returns(true);
        mockEnv.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(true);

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            mockEnv.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert - compression still happens but via temp files, not in-memory
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Matches("stream.realSrcFilePath_[0-9]*\\.txt.gz", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        Assert.Equal("none", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceCompressionType));
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));
    }

    [SFFact]
    public void TestUploadMemoryStreamWithSpillToFileCompressesCorrectly()
    {
        // Arrange — use a large repetitive payload so gzip is noticeably smaller
        UploadSetUpFile();

        _responseData.autoCompress = true;
        _responseData.command = nameof(CommandTypes.UPLOAD);
        var payload = string.Concat(Enumerable.Repeat("AAAAAAAAAA,BBBBBBBBBB,CCCCCCCCCC\n", 200));
        var rawBytes = Encoding.UTF8.GetBytes(payload);
        var memoryStream = new MemoryStream(rawBytes);

        var mockEnv = new Mock<IEnvironmentFacade>();
        mockEnv.Setup(e => e.GetBool(EnvVars.PutDisableInMemoryCompress)).Returns(true);
        mockEnv.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(true);

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            mockEnv.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert — dest (compressed) must be smaller than source (raw)
        var srcSize = long.Parse(GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileSize));
        var destSize = long.Parse(GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileSize));
        Assert.Equal(rawBytes.Length, srcSize);
        Assert.True(destSize < srcSize, $"Compressed size {destSize} should be smaller than raw size {srcSize}");
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));

        // The caller's stream must still be usable
        Assert.True(memoryStream.CanRead, "Caller's stream should not be disposed");
    }

    [SFFact]
    public void TestGetQueryWithMemoryStreamThrowsNotSupportedException()
    {
        // Arrange
        _responseData.command = nameof(CommandTypes.DOWNLOAD);
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        // Act & Assert
        Assert.Throws<NotSupportedException>(() =>
            new SFFileTransferAgent(GetQuery, _session, _responseData, new BorrowedMemoryStream(memoryStream, false)));
    }

    [SFFact]
    public void TestUploadMemoryStreamWithPathInPutCommand()
    {
        // Arrange
        UploadSetUpFile();

        _responseData.command = nameof(CommandTypes.UPLOAD);
        _responseData.src_locations = new List<string> { "subdir/data.csv" };
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, false),
            _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert - only the file name (not the directory) is preserved with "stream." prefix
        Assert.Equal(nameof(ResultStatus.UPLOADED), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Equal("stream.data.csv", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal("stream.data.csv", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
    }

    [SFFact]
    public void TestUploadDriversOwnMemoryStreamWithGZIPCompressionSpillsToFile()
    {
        // Arrange
        UploadSetUpFile();

        _responseData.autoCompress = true;
        _responseData.command = nameof(CommandTypes.UPLOAD);
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));

        // IsDriversOwn=true means canCompressSpillToFile=true, compression goes to temp file not in-memory
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(memoryStream, true),
            _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(nameof(ResultStatus.UPLOADED), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.Equal("none", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceCompressionType));
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));
    }

    [SFFact]
    public void TestUploadPreGzippedMemoryStreamDoesNotDisposeCallersStream()
    {
        // Arrange
        UploadSetUpFile();

        _responseData.autoCompress = true;
        _responseData.command = nameof(CommandTypes.UPLOAD);

        // Create a pre-gzipped memory stream
        var gzippedStream = new MemoryStream();
        using (var gzip = new GZipStream(gzippedStream, CompressionMode.Compress, leaveOpen: true))
            gzip.Write(Encoding.UTF8.GetBytes(FileContent));
        gzippedStream.Position = 0;

        // FILE_TRANSFER_MEMORY_THRESHOLD=-1 means all in-memory (no spill-to-file)
        _session = new SFSession(ConnectionStringMock + "FILE_TRANSFER_MEMORY_THRESHOLD=-1;", new SessionPropertiesContext());

        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            new BorrowedMemoryStream(gzippedStream, false),
            _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert - caller's stream must not be disposed
        Assert.Equal(nameof(ResultStatus.UPLOADED), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.True(gzippedStream.CanRead, "Caller's stream should not be disposed after upload");
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceCompressionType));
        Assert.Equal("gzip", GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationCompressionType));
    }

    [SFFact]
    public void TestUploadWithWildcardInTheFilename()
    {
        // Arrange
        UploadSetUpFile();

        // The file name used for creating multiple files
        var mockFileName = "testUploadWithMultipleFiles";
        var extension = "txt";

        // Create source location with wildcard in its filename
        _responseData.src_locations = new List<string>()
        {
            // Add wildcard in the source location
            $"{mockFileName}*.{extension}",
        };

        // Write the mock files
        var numberOfFiles = 3;
        for (var index = 0; index < numberOfFiles; index++)
        {
            File.WriteAllText($"{mockFileName}{index}.{extension}", FileContent);
        }

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();

        // Assert
        for (var index = 0; index < numberOfFiles; index++)
        {
            result.Next();

            // Assert the file is uploaded
            Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
            // Check the name of the source file and destination file are the same
            Assert.Contains(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
            Assert.Contains(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));

            File.Delete($"{mockFileName}{index}.{extension}");
        }
    }

    [SFFact]
    public void TestUploadWithWildcardInTheRootDirectory()
    {
        // Arrange
        UploadSetUpFile();

        // Create the mock directory and files
        var mockFileName = "testUploadWithMultipleDirectory.txt";
        var tempUploadRootDirectory = "mockDirectoryWithWildcardInRootDirectory";
        var numberOfDirectories = 3;

        for (var i = 0; i < numberOfDirectories; i++)
        {
            Directory.CreateDirectory($"{tempUploadRootDirectory}{i}");
            File.WriteAllText($"{tempUploadRootDirectory}{i}/{mockFileName}", FileContent);
        }

        // Create source location with wildcard in its filename
        _responseData.src_locations = new List<string>()
        {
            // Add wildcard in the source location
            $"{tempUploadRootDirectory}*/{mockFileName}",
        };

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();

        // Assert
        for (var i = 0; i < numberOfDirectories; i++)
        {
            result.Next();

            // Assert the file is uploaded
            Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
            // Check the name of the source file and destination file are the same
            Assert.Equal(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
            Assert.Equal(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));

            Directory.Delete($"{tempUploadRootDirectory}{i}", true);
        }
    }

    [SFFact]
    public void TestUploadWithWildcardInTheDirectoryPath()
    {
        // Arrange
        UploadSetUpFile();

        // Create the mock directory and files
        var mockFileName = "testUploadWithMultipleDirectory.txt";
        var tempUploadRootDirectory = "mockDirectoryWithWildcardInDirectoryPath";
        var mockPath = $"{tempUploadRootDirectory}/mockDirectory";
        var numberOfDirectories = 3;

        for (var i = 0; i < numberOfDirectories; i++)
        {
            Directory.CreateDirectory($"{mockPath}{i}");
            File.WriteAllText($"{mockPath}{i}/{mockFileName}", FileContent);
        }

        // Create source location with wildcard in its filename
        _responseData.src_locations = new List<string>()
        {
            // Add wildcard in the source location
            $"{mockPath}*/{mockFileName}",
        };

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();

        // Assert
        for (var i = 0; i < numberOfDirectories; i++)
        {
            result.Next();
            // Assert the file is uploaded
            Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
            // Check the name of the source file and destination file are the same
            Assert.Equal(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
            Assert.Equal(mockFileName, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
        }

        Directory.Delete(tempUploadRootDirectory, true);
    }

    [SFFact]
    public void TestUploadThrowsExceptionForMissingRootDirectoryWithWildcard()
    {
        // Arrange
        UploadSetUpFile();

        // Create the mock directory and files
        var mockFileName = "testUploadWithMultipleDirectory.txt";
        var tempUploadRootDirectory = "mockRootDirectoryWithWildcard";
        var tempUploadSecondDirectory = "secondDirectoryWithWilcard";
        var numberOfDirectories = 3;

        // Do not create the root directory

        // Create the second directory and write to file but the test should still fail
        for (var i = 0; i < numberOfDirectories; i++)
        {
            Directory.CreateDirectory($"{tempUploadSecondDirectory}{i}");
            File.WriteAllText($"{tempUploadSecondDirectory}{i}/{mockFileName}", FileContent);
        }

        // Create source location with wildcard in its filename
        _responseData.src_locations = new List<string>()
        {
            // Add wildcard in the source location
            $"{tempUploadRootDirectory}*/{tempUploadSecondDirectory}*/{mockFileName}",
        };

        // Set command to upload
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _fileTransferAgent = new SFFileTransferAgent(_putQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        Assert.Equal(_responseData.queryId, ex.QueryId);
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.IO_ERROR_ON_GETPUT_COMMAND);
        Assert.Matches($"No file found for: {tempUploadRootDirectory}\\*/{tempUploadSecondDirectory}\\*/{mockFileName}", ex.Message);

        for (var i = 0; i < numberOfDirectories; i++)
        {
            Directory.Delete($"{tempUploadSecondDirectory}{i}", true);
        }
    }

    private void DownloadSetUpFile()
    {
        // Download setup
        // Write mock file in the local location to download
        if (!Directory.Exists(_location))
        {
            Directory.CreateDirectory(_location);
        }
        File.WriteAllText(_location + t_realSourceFilePath, FileContent);
    }

    [SFFact]
    public void TestDownload()
    {
        // Arrange
        DownloadSetUpFile();

        // Set command to download
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(GetQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.DOWNLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        // Check the name of the source file and destination file are the same
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
    }

    [SFFact]
    public async Task TestDownloadAsync()
    {
        // Arrange
        DownloadSetUpFile();

        // Set command to download
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _fileTransferAgent = new SFFileTransferAgent(GetQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        await _fileTransferAgent.ExecuteAsync(CancellationToken.None).ConfigureAwait(false);
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.DOWNLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        // Check the name of the source file and destination file are the same
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.SourceFileName));
        Assert.Equal(t_realSourceFilePath, GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.DestinationFileName));
    }

    [SFFact]
    public void TestDownloadThrowsErrorFileNotFound()
    {
        // Arrange
        DownloadSetUpFile();

        // Use a fake file name to trigger the file error
        _responseData.src_locations = new List<string>()
        {
            "fakeFile.txt"
        };

        // Set command to download
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _fileTransferAgent = new SFFileTransferAgent(GetQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        Assert.Equal(_responseData.queryId, ex.QueryId);
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.IO_ERROR_ON_GETPUT_COMMAND);
        Assert.IsType<AggregateException>(ex.InnerException);
        var innerException = ((AggregateException)ex.InnerException)?.InnerExceptions[0];
        Assert.IsType<FileNotFoundException>(innerException);
        Assert.Matches("Could not find file .*", innerException?.Message);
    }

    [SFFact]
    public void TestDownloadThrowsErrorDirectoryNotFound()
    {
        // Arrange
        DownloadSetUpFile();

        // Delete the directory to trigger the directory error
        if (Directory.Exists(_location))
        {
            Directory.Delete(_location, true);
        }

        // Set command to download
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _fileTransferAgent = new SFFileTransferAgent(GetQuery,
            _session,
            _responseData,
            _environmentFacade.Object
        );

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        Assert.Equal(_responseData.queryId, ex.QueryId);
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.IO_ERROR_ON_GETPUT_COMMAND);
        Assert.IsType<AggregateException>(ex.InnerException);
        var innerException = ((AggregateException)ex.InnerException)?.InnerExceptions[0];
        Assert.IsType<DirectoryNotFoundException>(innerException);
        Assert.Matches("Could not find a part of the path .*", innerException?.Message);
    }

    [SFFact]
    public void TestGetFilePathWithoutSpacesFromPutCommand()
    {
        TestGetFilePathFromPutCommand("PUT file://" + s_filePathWithoutSpaces + " @TestStage", s_filePathWithoutSpaces);
    }

    [SFFact]
    public void TestGetFilePathWithSpacesFromPutCommand()
    {
        TestGetFilePathFromPutCommand("PUT file://" + s_filePathWithSpaces + "  @TestStage", s_filePathWithSpaces);
    }

    [SFFact]
    public void TestGetFilePathWithoutSpacesAndWithSingleQuotesFromPutCommand()
    {
        TestGetFilePathFromPutCommand("PUT 'file://" + s_filePathWithoutSpaces + "' @TestStage", s_filePathWithoutSpaces);
    }

    [SFFact]
    public void TestGetFilePathWithSpacesAndWithSingleQuotesFromPutCommand()
    {
        TestGetFilePathFromPutCommand("PUT 'file://" + s_filePathWithSpaces + "'  @TestStage", s_filePathWithSpaces);
    }

    private static void TestGetFilePathFromPutCommand(string query, string expectedFilePath)
    {
        var actualFilePath = SFFileTransferAgent.GetFilePathFromPutCommand(query);
        Assert.Equal(expectedFilePath, actualFilePath);
    }

    [SFTheory]
    [InlineData(SFRemoteStorageUtil.LOCAL_FS, true)]
    [InlineData("local_fs", true)]
    [InlineData("Local_Fs", true)]
    [InlineData("S3", false)]
    [InlineData("AZURE", false)]
    [InlineData("GCS", false)]
    public void TestThatStorageClientTypeMatchesLocalFsCaseInsensitively(string locationType, bool expectedLocal)
    {
        // Arrange
        var stageInfo = new PutGetStageInfo { locationType = locationType };

        // Act
        var actual = SFFileTransferAgent.GetStorageClientType(stageInfo);

        // Assert
        Assert.Equal(expectedLocal ? StorageClientType.LOCAL : StorageClientType.REMOTE, actual);
    }

    [SFTheory]
    [InlineData(SFRemoteStorageUtil.LOCAL_FS)]
    [InlineData("local_fs")]
    [InlineData("Local_Fs")]
    public void TestThatUploadToLocalFsStageFailsWhenNotEnabled(string locationType)
    {
        // Arrange
        UploadSetUpFile();
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _responseData.stageInfo.locationType = locationType;
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
        _fileTransferAgent = new SFFileTransferAgent(_putQuery, _session, _responseData, _environmentFacade.Object);

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        AssertLocalFsStageDisabled(ex);
        Assert.False(Directory.Exists(_location));
    }

    [SFFact]
    public async Task TestThatUploadAsyncToLocalFsStageFailsWhenNotEnabled()
    {
        // Arrange
        UploadSetUpFile();
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
        _fileTransferAgent = new SFFileTransferAgent(_putQuery, _session, _responseData, _environmentFacade.Object);

        // Act
        var ex = await Assert.ThrowsAsync<SnowflakeDbException>(() => _fileTransferAgent.ExecuteAsync(CancellationToken.None)).ConfigureAwait(false);

        // Assert
        AssertLocalFsStageDisabled(ex);
        Assert.False(Directory.Exists(_location));
    }

    [SFFact]
    public void TestThatUploadMemoryStreamToLocalFsStageFailsWhenNotEnabled()
    {
        // Arrange
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
        var memoryStream = new MemoryStream(Encoding.UTF8.GetBytes(FileContent));
        _fileTransferAgent = new SFFileTransferAgent(_putQuery, _session, _responseData,
            new BorrowedMemoryStream(memoryStream, false), _environmentFacade.Object);

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        AssertLocalFsStageDisabled(ex);
        Assert.False(Directory.Exists(_location));
    }

    [SFFact]
    public void TestThatDownloadFromLocalFsStageFailsWhenNotEnabled()
    {
        // Arrange
        DownloadSetUpFile();
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
        _fileTransferAgent = new SFFileTransferAgent(GetQuery, _session, _responseData, _environmentFacade.Object);

        // Act
        var ex = Assert.Throws<SnowflakeDbException>(() => _fileTransferAgent.Execute());

        // Assert
        AssertLocalFsStageDisabled(ex);
        Assert.False(Directory.Exists(t_localLocation));
    }

    [SFFact]
    public async Task TestThatDownloadAsyncFromLocalFsStageFailsWhenNotEnabled()
    {
        // Arrange
        DownloadSetUpFile();
        _responseData.command = CommandTypes.DOWNLOAD.ToString();
        _responseData.queryId = Guid.NewGuid().ToString();
        _environmentFacade.Setup(e => e.GetBool(EnvVars.EnableLocalFsStage)).Returns(false);
        _fileTransferAgent = new SFFileTransferAgent(GetQuery, _session, _responseData, _environmentFacade.Object);

        // Act
        var ex = await Assert.ThrowsAsync<SnowflakeDbException>(() => _fileTransferAgent.ExecuteAsync(CancellationToken.None)).ConfigureAwait(false);

        // Assert
        AssertLocalFsStageDisabled(ex);
        Assert.False(Directory.Exists(t_localLocation));
    }

    [SFFact]
    public void TestThatLowercaseLocalFsStageUsesLocalStorageWhenEnabled()
    {
        // Arrange
        UploadSetUpFile();
        _responseData.command = CommandTypes.UPLOAD.ToString();
        _responseData.stageInfo.locationType = "local_fs";
        _fileTransferAgent = new SFFileTransferAgent(_putQuery, _session, _responseData, _environmentFacade.Object);

        // Act
        _fileTransferAgent.Execute();
        var result = _fileTransferAgent.Result();
        result.Next();

        // Assert
        Assert.Equal(ResultStatus.UPLOADED.ToString(), GetResultValue(result, SFResultSet.PutGetResponseRowTypeInfo.ResultStatus));
        Assert.True(File.Exists(Path.Combine(_location, t_realSourceFilePath)));
    }

    private void AssertLocalFsStageDisabled(SnowflakeDbException ex)
    {
        SnowflakeDbExceptionAssert.HasErrorCode(ex, SFError.LOCAL_FS_STAGE_DISABLED);
        Assert.Equal(_responseData.queryId, ex.QueryId);
        Assert.Contains(EnvVars.EnableLocalFsStage.Name, ex.Message);
    }
}
