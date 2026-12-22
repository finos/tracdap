/*
 * Licensed to the Fintech Open Source Foundation (FINOS) under one or
 * more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * FINOS licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the
 * License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.finos.tracdap.common.exec.local;

import org.finos.tracdap.common.exception.*;
import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.MetadataConstants;

import org.finos.tracdap.config.RuntimeConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;


public class LocalBatchExecutor implements IBatchExecutor<LocalBatchState> {

    public static final String CONFIG_VENV_PATH = "venvPath";
    public static final String CONFIG_BATCH_DIR = "batchDir";
    public static final String CONFIG_BATCH_PERSIST = "batchPersist";

    /**
     * Optional whitespace-separated command prefix prepended before the batch command
     * (for example, {@code /usr/bin/sudo -n -u trac_runtime -g trac -- /opt/trac/runtime/bin/trac-job-launch}).
     * Blank or unset values are treated as unset.
     */
    public static final String CONFIG_LAUNCH_PREFIX = "launchPrefix";

    /**
     * Optional whitespace- or comma-separated list of additional environment variable names
     * copied from the orchestrator environment into the batch process when set.
     * Blank or unset values pass no additional variables.
     */
    public static final String CONFIG_ENV_PASS_THROUGH = "envPassThrough";

    public static final String PROCESS_USERNAME_PROPERTY = "user.name";

    private static final String JOB_DIR_TEMPLATE = "tracdap_%s_";

    private static final boolean IS_WINDOWS = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("windows");
    private static final String PYTHON_EXE = IS_WINDOWS ? "python.exe" : "python";
    private static final String VENV_BIN_SUBDIR = IS_WINDOWS ? "Scripts" : "bin";
    private static final String VENV_ENV_VAR = "VIRTUAL_ENV";
    private static final List<String> TRAC_CMD_ARGS = List.of("-m", "tracdap.rt.launch");

    private static final Set<String> POSIX_ENV_ALLOWLIST = Set.of(
            "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
            "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
            "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
            "http_proxy", "https_proxy", "no_proxy");

    private static final Set<String> WINDOWS_ENV_ALLOWLIST = Set.of(
            "SystemRoot", "WINDIR", "TEMP", "TMP",
            "PATHEXT", "COMSPEC", "LOCALAPPDATA", "USERPROFILE");

    private static final Set<String> POSIX_ENV_ALLOWLIST_UPPER = POSIX_ENV_ALLOWLIST.stream()
            .map(s -> s.toUpperCase(Locale.ROOT))
            .collect(Collectors.toUnmodifiableSet());

    private static final Set<String> WINDOWS_ENV_ALLOWLIST_UPPER = WINDOWS_ENV_ALLOWLIST.stream()
            .map(s -> s.toUpperCase(Locale.ROOT))
            .collect(Collectors.toUnmodifiableSet());

    private static final String PERMS_BATCH_DIR = "rwxr-x---";
    private static final String PERMS_CONFIG_VOLUME = "rwxr-x---";
    private static final String PERMS_CONFIG_FILE = "rw-r-----";
    private static final String PERMS_SCRATCH_VOLUME = "rwxrwx---";
    private static final String PERMS_OUTPUT_VOLUME = "rwx------";

    private static final long STOP_EOF_GRACE_SECONDS = 9L;
    private static final long DIRECT_EOF_GRACE_SECONDS = 2L;
    private static final long DIRECT_TERM_GRACE_SECONDS = 2L;

    private static final String BATCH_FAILED_MESSAGE = "Local batch terminated with non-zero exit code [%d]";

    // Do not enable the runtime API for local batches yet (i.e. stick with the current behavior)
    private static final List<Feature> EXECUTOR_FEATURES = List.of(Feature.OUTPUT_VOLUMES);

    private final Logger log = LoggerFactory.getLogger(getClass());

    private final Path tracRuntimeVenv;
    private final Path batchRootDir;
    private final boolean batchPersist;
    private final List<String> launchPrefix;
    private final Set<String> envPassThrough;
    private final String batchUser;

    private final Map<Long, Process> processMap = new HashMap<>();
    private final Set<Long> completionLog = new HashSet<>();

    public LocalBatchExecutor(Properties properties) {

        this.tracRuntimeVenv = prepareVenvPath(properties);
        this.batchRootDir = prepareBatchRootDir(properties);
        this.batchPersist = prepareBatchPersist(properties);
        this.launchPrefix = prepareLaunchPrefix(properties);
        this.envPassThrough = prepareEnvPassThrough(properties);
        this.batchUser = lookupBatchUser();
    }

    @Override
    public void start() {

        log.info("Local executor is starting up...");
    }

    @Override
    public void stop() {

        log.info("Local executor is shutting down...");
    }

    @Override
    public boolean hasFeature(Feature feature) {
        return EXECUTOR_FEATURES.contains(feature);
    }

    @Override
    public LocalBatchState createBatch(String jobKey) {

        try {

            var batchDirPrefix = String.format(JOB_DIR_TEMPLATE, jobKey.toLowerCase());
            var batchDir = (batchRootDir != null)
                    ? Files.createTempDirectory(batchRootDir, batchDirPrefix)
                    : Files.createTempDirectory(batchDirPrefix);

            var batchDirOwner = Files.getOwner(batchDir);

            if (batchUser != null && batchDirOwner != null && !batchUser.equals(batchDirOwner.getName())) {

                fixSandboxPermissions(batchDir);
                batchDirOwner = Files.getOwner(batchDir);
            }

            setPosixPermissions(batchDir, PERMS_BATCH_DIR);

            var batchState = new LocalBatchState(batchDir.toString());

            log.info("Job [{}] sandbox directory created: [{}], owner = [{}]", jobKey, batchDir, batchDirOwner);

            return batchState;
        }
        catch (IOException e) {

            var errorMessage = String.format(
                    "Job [%s] failed to create sandbox directory: %s",
                    jobKey, e.getMessage());

            log.error(errorMessage, e);
            throw new EExecutorFailure(errorMessage, e);
        }
    }

    @Override
    public LocalBatchState addVolume(String jobKey, LocalBatchState state, String volumeName, BatchVolumeType volumeType) {

        try {

            var batchState = validState(state);

            var isValid = MetadataConstants.VALID_IDENTIFIER.matcher(volumeName);
            var isReserved = MetadataConstants.TRAC_RESERVED_IDENTIFIER.matcher(volumeName);

            if (!isValid.matches()) {

                var errorMsg = String.format(
                        "Job [%s] requested volume name is not a valid identifier: [%s]",
                        jobKey, volumeName);

                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }

            if (isReserved.matches()) {

                var errorMsg = String.format(
                        "Job [%s] requested volume name is a reserved identifier: [%s]",
                        jobKey, volumeName);

                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }

            // Since volumeName is an identifier, it cannot be an absolute path

            var batchDir = Path.of(batchState.getBatchDir());
            var volumeDir = batchDir.resolve(volumeName);
            var targetPerms = volumePermissions(volumeType);

            if (isPosixFileStore(batchDir)) {
                var attrs = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString(targetPerms));
                Files.createDirectory(volumeDir, attrs);
            }
            else {
                Files.createDirectory(volumeDir);
            }

            // Re-apply explicitly in case a stricter process umask masked group bits (e.g. SCRATCH_VOLUME 0770)
            setPosixPermissions(volumeDir, targetPerms);

            return batchState.withVolume(volumeName);
        }
        catch (AccessDeniedException e) {

            // Permissions errors reported as executor access error

            var errorMessage = String.format(
                    "Job [%s] failed to create batch volume [%s]: %s",
                    jobKey, volumeName, e.getMessage());

            log.error(errorMessage, e);
            throw new EExecutorAccess(errorMessage, e);
        }
        catch (IOException e) {

            var errorMessage = String.format(
                    "Job [%s] failed to create batch volume [%s]: %s",
                    jobKey, volumeName, e.getMessage());

            log.error(errorMessage, e);
            throw new EExecutorFailure(errorMessage, e);
        }
    }

    @Override
    public LocalBatchState addFile(String jobKey, LocalBatchState state, String volumeName, String fileName, byte[] fileContent) {

        try {

            var batchState = validState(state);
            var process = processMap.get(batchState.getPid());

            if (!batchState.getVolumes().contains(volumeName)) {
                var errorMsg = String.format("Requested Volume does not exist: [%s]", volumeName);
                log.error(errorMsg);
                throw new ETracInternal(errorMsg);
            }

            if (process != null ){
                log.error("writeFile() called after process was started");
                throw new ETracInternal("writeFile() called after process was started");
            }

            var batchDir = Path.of(batchState.getBatchDir());
            var volumeDir = batchDir.resolve(volumeName);
            var filePath = resolveVolumePath(volumeDir, fileName, false);

            if (filePath == null) {
                var errorMsg = String.format(
                        "Job [%s] requested file path escapes volume [%s]: [%s]",
                        jobKey, volumeName, fileName);
                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }

            validateExistingVolumePath(jobKey, volumeDir, filePath, volumeName, fileName);

            if (isPosixFileStore(volumeDir)) {
                var targetPerms = PosixFilePermissions.fromString(PERMS_CONFIG_FILE);
                var attrs = PosixFilePermissions.asFileAttribute(targetPerms);
                var options = Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                try (var channel = Files.newByteChannel(filePath, options, attrs)) {
                    var buffer = ByteBuffer.wrap(fileContent);
                    while (buffer.hasRemaining()) {
                        channel.write(buffer);
                    }
                }
                boolean appliedViaSecureStream = false;
                try (var dirStream = Files.newDirectoryStream(filePath.getParent())) {
                    if (dirStream instanceof SecureDirectoryStream) {
                        var view = ((SecureDirectoryStream<Path>) dirStream).getFileAttributeView(
                                filePath.getFileName(), PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
                        if (view != null) {
                            var writtenAttrs = view.readAttributes();
                            if (writtenAttrs.isSymbolicLink()) {
                                var errorMsg = String.format(
                                        "Job [%s] file path resolved to symbolic link in volume [%s]: [%s]",
                                        jobKey, volumeName, fileName);
                                log.error(errorMsg);
                                throw new EExecutorAccess(errorMsg);
                            }
                            if (!writtenAttrs.permissions().equals(targetPerms)) {
                                view.setPermissions(targetPerms);
                            }
                            appliedViaSecureStream = true;
                        }
                    }
                }
                if (!appliedViaSecureStream) {
                    var writtenAttrs = Files.readAttributes(filePath, PosixFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    if (writtenAttrs.isSymbolicLink()) {
                        var errorMsg = String.format(
                                "Job [%s] file path resolved to symbolic link in volume [%s]: [%s]",
                                jobKey, volumeName, fileName);
                        log.error(errorMsg);
                        throw new EExecutorAccess(errorMsg);
                    }
                    if (!writtenAttrs.permissions().equals(targetPerms)) {
                        setPosixPermissions(filePath, PERMS_CONFIG_FILE);
                    }
                }
            }
            else {
                Files.write(filePath, fileContent, StandardOpenOption.CREATE_NEW);
            }

            return batchState;
        }
        catch (IOException e) {

            // Includes FileAlreadyExistsException

            // TODO
            throw new RuntimeException("TODO", e);
        }
    }

    @Override
    public LocalBatchState submitBatch(String jobKey, LocalBatchState jobState, BatchConfig batchConfig) {

        try {

            var launchCmd = batchConfig.getLaunchCmd();
            var launchArgs = batchConfig.getLaunchArgs();

            var batchState = validState(jobState);
            var batchDir = Paths.get(batchState.getBatchDir());

            var pythonExe = tracRuntimeVenv.resolve(VENV_BIN_SUBDIR).resolve(PYTHON_EXE).toString();
            var decodedArgs = launchArgs.stream()
                    .map(arg -> decodeLaunchArg(jobKey, arg, batchState))
                    .collect(Collectors.toList());

            var processArgs = new ArrayList<String>();
            processArgs.addAll(launchPrefix);

            // Override launch command for TRAC to handle Windows execution environment
            if (launchCmd.isTrac()) {
                processArgs.add(pythonExe);
                processArgs.addAll(TRAC_CMD_ARGS);
            }
            else {
                processArgs.add(launchCmd.command());
                launchCmd.commandArgs().stream()
                        .map(arg -> decodeLaunchArg(jobKey, arg, batchState))
                        .forEach(processArgs::add);
            }

            processArgs.addAll(decodedArgs);

            if (batchPersist)
                processArgs.add("--scratch-dir-persist");

            var pb = new ProcessBuilder();
            pb.command(processArgs);
            pb.directory(batchDir.toFile());

            var env = pb.environment();
            var filteredEnv = filterEnvironment(env);
            env.clear();
            env.putAll(filteredEnv);
            env.put(VENV_ENV_VAR, tracRuntimeVenv.toString());
            env.putAll(batchConfig.getEnvironment());

            if (batchConfig.isRedirectOutput()) {

                var stdOut = decodeLaunchArg(jobKey, batchConfig.getStdOut(), batchState);
                var stdOutPath = Paths.get(stdOut);
                pb.redirectOutput(stdOutPath.toFile());

                var stdErr = decodeLaunchArg(jobKey, batchConfig.getStdErr(), batchState);
                var stdErrPath = Paths.get(stdErr);
                pb.redirectError(stdErrPath.toFile());
            }

            var process = pb.start();

            processMap.put(process.pid(), process);

            logBatchStart(jobKey, pb, process);

            return batchState.withPid(process.pid());
        }
        catch (IOException e) {
            e.printStackTrace();
            // TODO
            throw new RuntimeException("TODO");
        }
    }

    @Override
    public LocalBatchState cancelBatch(String batchKey, LocalBatchState batchState) {

        // This should never be called, the executor does not advertise cancellation in its features
        throw new ETracInternal("Local executor does not support batch cancellation");
    }

    @Override
    public void deleteBatch(String jobKey, LocalBatchState state) {

        var batchState = validState(state);
        var batchDir = Paths.get(batchState.getBatchDir());
        var pid = batchState.getPid();

        try {

            var process = pid != 0L
                    ? processMap.get(pid)
                    : null;

            if (process != null) {
                try {
                    // Close stdin first to signal EOF to the wrapper supervisor (or child process).
                    closeQuietly(process.getOutputStream());

                    if (process.isAlive()) {
                        log.warn("Process for job [{}] is not complete, shutting it down", jobKey);
                        stopProcess(jobKey, process);
                    }
                }
                finally {
                    closeQuietly(process.getOutputStream());
                    closeQuietly(process.getInputStream());
                    closeQuietly(process.getErrorStream());
                }
            }
            else if (pid != 0L) {
                log.warn("Process handle not found for job [{}] (pid [{}]), skipping termination", jobKey, pid);
            }

            if (!batchPersist) {

                if (Files.exists(batchDir, LinkOption.NOFOLLOW_LINKS)) {

                    log.info("Cleaning up sandbox directory [{}]...", batchDir);

                    revokeGroupPermissionsBeforeCleanup(batchDir);
                    deleteDirectoryTree(batchDir);
                }
                else {
                    log.debug("Sandbox directory [{}] does not exist, skipping cleanup", batchDir);
                }
            }
            else {

                log.info("Sandbox directory [{}] will be retained", batchDir);
            }
        }
        finally {

            if (pid != 0L) {
                processMap.remove(pid);
                completionLog.remove(pid);
            }
        }
    }

    @Override public BatchStatus
    getBatchStatus(String jobKey, LocalBatchState jobState) {

        try {

            var batchState = validState(jobState);
            var process = processMap.get(batchState.getPid());

            if (process == null)
                throw new EUnexpected();  // TODO

            if (process.isAlive())
                return new BatchStatus(BatchStatusCode.RUNNING);

            logBatchComplete(jobKey, process);

            if (process.exitValue() == 0)
                return new BatchStatus(BatchStatusCode.SUCCEEDED);

            // Job has failed - set a generic failure message in the status
            // Batch executor is generic and only knows about generic processes
            // The TRAC job executor can try to get more meaningful info from the logs

            var statusMessage = String.format(BATCH_FAILED_MESSAGE, process.exitValue());

            return new BatchStatus(BatchStatusCode.FAILED, statusMessage);
        }
        catch (RuntimeException e) {
            e.printStackTrace();
            // TODO
            throw new RuntimeException("TODO");
        }
    }

    @Override
    public boolean hasOutputFile(String jobKey, LocalBatchState state, String volumeName, String fileName) {

        var batchState = validState(state);
        var process = processMap.get(batchState.getPid());

        if (!batchState.getVolumes().contains(volumeName)) {
            var errorMsg = String.format("Volume for output file does not exist: [%s]", volumeName);
            log.error(errorMsg);
            throw new ETracInternal(errorMsg);
        }

        if (process == null || process.isAlive()){
            log.error("hasOutputFile() called before process is complete");
            throw new ETracInternal("readFile() called before process is complete");
        }

        var batchDir = Path.of(batchState.getBatchDir());
        var volumeDir = batchDir.resolve(volumeName);
        var resolved = resolveSafeOutputFile(volumeDir, fileName);

        return resolved.status == OutputFileStatus.OK;
    }

    @Override
    public byte[] getOutputFile(String jobKey, LocalBatchState state, String volumeName, String fileName) {

        try {

            var batchState = validState(state);
            var process = processMap.get(batchState.getPid());

            if (!batchState.getVolumes().contains(volumeName)) {
                var errorMsg = String.format("Volume for output file does not exist: [%s]", volumeName);
                log.error(errorMsg);
                throw new ETracInternal(errorMsg);
            }

            if (process == null || process.isAlive()){
                log.error("getOutputFile() called before process is complete");
                throw new ETracInternal("getOutputFile() called before process is complete");
            }

            var batchDir = Path.of(batchState.getBatchDir());
            var volumeDir = batchDir.resolve(volumeName);
            var resolved = resolveSafeOutputFile(volumeDir, fileName);

            if (resolved.status == OutputFileStatus.NOT_FOUND) {
                var message = String.format("Executor read failed for [%s]: File not found", fileName);
                throw new EExecutorFailure(message);
            }

            if (resolved.status == OutputFileStatus.UNSAFE) {
                var message = String.format(
                        "Executor read denied for [%s]: path is not a regular file within volume [%s]",
                        fileName, volumeName);
                log.error(message);
                throw new EExecutorAccess(message);
            }

            var readOptions = IS_WINDOWS
                    ? new OpenOption[] { StandardOpenOption.READ }
                    : new OpenOption[] { StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS };

            try (var stream = Files.newInputStream(resolved.path, readOptions)) {
                return stream.readAllBytes();
            }
        }
        // TODO: These error messages will not be meaningful to users
        catch (NoSuchFileException e) {
            var message = String.format("Executor read failed for [%s]: File not found", fileName);
            throw new EExecutorFailure(message, e);
        }
        catch (IOException e) {
            var message = String.format("Executor read failed for [%s]: %s", fileName, e.getMessage());
            throw new EExecutorFailure(message, e);
        }
    }

    @Override
    public InetSocketAddress getBatchAddress(String batchKey, LocalBatchState batchState) {

        // This should never be called, the executor does not advertise expose_port in its features
        throw new ETracInternal("Local executor does not support expose_port");
    }

    @Override
    public LocalBatchState configureBatchStorage(
            String batchKey, LocalBatchState batchState,
            RuntimeConfig sysConfig, Consumer<RuntimeConfig> sysConfigUpdate) {

        // This should never be called, the executor does not advertise storage_mapping in its features
        throw new ETracInternal("Local executor does not support storage_mapping");
    }

    private Path prepareVenvPath(Properties properties) {

        var venvPath = properties.getProperty(CONFIG_VENV_PATH);

        if (venvPath == null) {

            var err = String.format("Local executor config is missing a required property: [%s]", CONFIG_VENV_PATH);
            log.error(err);
            throw new EStartup(err);
        }

        var tracRuntimeVenv = Paths.get(venvPath)
                .toAbsolutePath()
                .normalize();

        if (!Files.exists(tracRuntimeVenv) || !Files.isDirectory(tracRuntimeVenv)) {
            var err = String.format("Local executor venv path is not a valid directory: [%s]", tracRuntimeVenv);
            log.error(err);
            throw new EStartup(err);
        }

        return tracRuntimeVenv;
    }

    private Path prepareBatchRootDir(Properties properties) {

        var batchDir = properties.getProperty(CONFIG_BATCH_DIR);

        if (batchDir == null)
            return null;

        var batchRootDir = Paths.get(batchDir)
                .toAbsolutePath()
                .normalize();

        if (!Files.exists(batchRootDir) || !Files.isDirectory(batchRootDir) || !Files.isWritable(batchRootDir)) {
            var err = String.format("Local executor batch dir is not a writable directory: [%s]", batchRootDir);
            log.error(err);
            throw new EStartup(err);
        }

        return batchRootDir;
    }

    private boolean prepareBatchPersist(Properties properties) {

        var batchPersist = properties.getProperty(CONFIG_BATCH_PERSIST);

        if (batchPersist == null)
            return false;

        return Boolean.parseBoolean(batchPersist);
    }

    private List<String> prepareLaunchPrefix(Properties properties) {

        var rawPrefix = properties.getProperty(CONFIG_LAUNCH_PREFIX);

        if (rawPrefix == null || rawPrefix.isBlank())
            return List.of();

        return List.of(rawPrefix.strip().split("\\s+"));
    }

    private Set<String> prepareEnvPassThrough(Properties properties) {

        var raw = properties.getProperty(CONFIG_ENV_PASS_THROUGH);

        if (raw == null || raw.isBlank())
            return Set.of();

        var result = new LinkedHashSet<String>();
        for (var token : raw.strip().split("[\\s,]+")) {
            if (!token.isEmpty()) {
                result.add(IS_WINDOWS ? token.toUpperCase(Locale.ROOT) : token);
            }
        }
        return Collections.unmodifiableSet(result);
    }

    private Map<String, String> filterEnvironment(Map<String, String> source) {

        var filtered = new LinkedHashMap<String, String>();

        for (var entry : source.entrySet()) {
            var key = entry.getKey();
            if (isAllowedEnvVar(key))
                filtered.put(key, entry.getValue());
        }

        return filtered;
    }

    private boolean isAllowedEnvVar(String key) {

        if (IS_WINDOWS) {
            var upper = key.toUpperCase(Locale.ROOT);
            return POSIX_ENV_ALLOWLIST_UPPER.contains(upper)
                    || WINDOWS_ENV_ALLOWLIST_UPPER.contains(upper)
                    || envPassThrough.contains(upper);
        }

        return POSIX_ENV_ALLOWLIST.contains(key) || envPassThrough.contains(key);
    }

    private String volumePermissions(BatchVolumeType volumeType) {

        switch (volumeType) {
            case CONFIG_VOLUME:
                return PERMS_CONFIG_VOLUME;
            case SCRATCH_VOLUME:
                return PERMS_SCRATCH_VOLUME;
            case OUTPUT_VOLUME:
                return PERMS_OUTPUT_VOLUME;
            default:
                throw new EUnexpected();
        }
    }

    private boolean isPosixFileStore(Path path) {

        return Files.getFileAttributeView(path, PosixFileAttributeView.class) != null;
    }

    private void setPosixPermissions(Path path, String permString) throws IOException {

        if (isPosixFileStore(path)) {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(permString));
        }
    }

    private void revokeGroupPermissionsBeforeCleanup(Path batchDir) {

        if (!isPosixFileStore(batchDir))
            return;

        if (Files.isSymbolicLink(batchDir) || !Files.isDirectory(batchDir, LinkOption.NOFOLLOW_LINKS))
            return;

        try {
            setPosixPermissions(batchDir, PERMS_OUTPUT_VOLUME);
        }
        catch (IOException e) {
            log.debug("Could not tighten sandbox root [{}] before cleanup: {}", batchDir, e.getMessage());
        }

        try (var stream = Files.newDirectoryStream(batchDir)) {
            for (var entry : stream) {
                if (!Files.isSymbolicLink(entry) && Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    try {
                        setPosixPermissions(entry, PERMS_OUTPUT_VOLUME);
                    }
                    catch (IOException e) {
                        log.debug("Could not tighten volume directory [{}] before cleanup: {}", entry, e.getMessage());
                    }
                }
            }
        }
        catch (IOException | DirectoryIteratorException e) {
            log.debug("Could not list sandbox root [{}] before cleanup: {}", batchDir, e.getMessage());
        }
    }

    private void deleteDirectoryTree(Path batchDir) {

        boolean needsWalkFallback = false;

        try {
            if (Files.isSymbolicLink(batchDir) || !Files.isDirectory(batchDir, LinkOption.NOFOLLOW_LINKS)) {
                Files.deleteIfExists(batchDir);
                return;
            }

            try (var stream = Files.newDirectoryStream(batchDir)) {
                if (stream instanceof SecureDirectoryStream) {
                    deleteSecureTree((SecureDirectoryStream<Path>) stream, batchDir);
                }
                else {
                    needsWalkFallback = true;
                }
            }
        }
        catch (IOException | DirectoryIteratorException e) {
            log.warn("Failed to clean up sandbox directory [{}]: {}", batchDir, e.getMessage(), e);
        }

        if (needsWalkFallback) {
            deleteDirectoryWalkTree(batchDir);
            return;
        }

        try {
            Files.deleteIfExists(batchDir);
        }
        catch (IOException e) {
            log.warn("Failed to delete sandbox directory [{}]: {}", batchDir, e.getMessage(), e);
        }
    }

    private void deleteSecureTree(SecureDirectoryStream<Path> dirStream, Path currentDir) {

        try {
            for (var entry : dirStream) {
                var entryName = entry.getFileName();
                var entryPath = currentDir.resolve(entryName);

                try {
                    var attrs = dirStream.getFileAttributeView(entryName, BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS)
                            .readAttributes();

                    if (attrs.isDirectory()) {
                        try (var subStream = dirStream.newDirectoryStream(entryName, LinkOption.NOFOLLOW_LINKS)) {
                            deleteSecureTree(subStream, entryPath);
                        }
                        catch (IOException | DirectoryIteratorException e) {
                            log.warn("Failed to traverse sandbox directory [{}]: {}", entryPath, e.getMessage(), e);
                        }
                        dirStream.deleteDirectory(entryName);
                    }
                    else {
                        dirStream.deleteFile(entryName);
                    }
                }
                catch (IOException e) {
                    log.warn("Failed to delete sandbox entry [{}]: {}", entryPath, e.getMessage(), e);
                }
            }
        }
        catch (DirectoryIteratorException e) {
            log.warn("Failed to iterate sandbox directory [{}]: {}", currentDir, e.getMessage(), e);
        }
    }

    private void deleteDirectoryWalkTree(Path batchDir) {

        try {
            Files.walkFileTree(batchDir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    try {
                        Files.deleteIfExists(file);
                    }
                    catch (IOException e) {
                        log.warn("Failed to delete sandbox file [{}]: {}", file, e.getMessage(), e);
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    log.warn("Failed to visit sandbox entry [{}]: {}", file, exc.getMessage(), exc);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) {
                    if (exc != null) {
                        log.warn("Error traversing sandbox directory [{}]: {}", dir, exc.getMessage(), exc);
                    }
                    try {
                        Files.deleteIfExists(dir);
                    }
                    catch (IOException e) {
                        log.warn("Failed to delete sandbox directory [{}]: {}", dir, e.getMessage(), e);
                    }
                    return FileVisitResult.CONTINUE;
                }
            });
        }
        catch (IOException e) {
            log.warn("Failed to clean up sandbox directory [{}]: {}", batchDir, e.getMessage(), e);
        }
    }

    private void stopProcess(String jobKey, Process process) {

        try {
            if (!launchPrefix.isEmpty()) {
                if (!process.waitFor(STOP_EOF_GRACE_SECONDS, TimeUnit.SECONDS)) {
                    log.warn("Process for job [{}] did not exit within {}s after stdin EOF, attempting forced termination",
                            jobKey, STOP_EOF_GRACE_SECONDS);
                    process.destroyForcibly();
                    if (!process.waitFor(DIRECT_TERM_GRACE_SECONDS, TimeUnit.SECONDS) && process.isAlive()) {
                        log.warn("Process for job [{}] is still alive after forced termination attempt", jobKey);
                    }
                }
            }
            else {
                if (process.waitFor(DIRECT_EOF_GRACE_SECONDS, TimeUnit.SECONDS))
                    return;

                process.destroy();
                if (process.waitFor(DIRECT_TERM_GRACE_SECONDS, TimeUnit.SECONDS))
                    return;

                log.warn("Process for job [{}] did not exit after SIGTERM, forcibly terminating", jobKey);
                process.destroyForcibly();
                process.waitFor(DIRECT_TERM_GRACE_SECONDS, TimeUnit.SECONDS);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for job [{}] to terminate", jobKey, e);
        }
    }

    private void closeQuietly(Closeable stream) {

        if (stream == null)
            return;

        try {
            stream.close();
        }
        catch (IOException e) {
            log.debug("Failed to close process stream: {}", e.getMessage());
        }
    }

    private enum OutputFileStatus {
        OK,
        NOT_FOUND,
        UNSAFE
    }

    private static final class OutputFileResolution {
        final OutputFileStatus status;
        final Path path;

        private OutputFileResolution(OutputFileStatus status, Path path) {
            this.status = status;
            this.path = path;
        }

        static OutputFileResolution ok(Path path) {
            return new OutputFileResolution(OutputFileStatus.OK, path);
        }

        static OutputFileResolution notFound() {
            return new OutputFileResolution(OutputFileStatus.NOT_FOUND, null);
        }

        static OutputFileResolution unsafe() {
            return new OutputFileResolution(OutputFileStatus.UNSAFE, null);
        }
    }

    private Path resolveVolumePath(Path volumeDir, String pathArg, boolean allowVolumeRoot) {

        if (pathArg == null)
            return null;

        if (allowVolumeRoot && pathArg.isEmpty())
            return volumeDir.toAbsolutePath().normalize();

        if (pathArg.isBlank())
            return null;

        final Path relativeName;
        try {
            relativeName = Path.of(pathArg);
        }
        catch (InvalidPathException e) {
            return null;
        }

        if (relativeName.isAbsolute() || relativeName.getRoot() != null)
            return null;

        for (var component : relativeName) {
            if ("..".equals(component.toString()))
                return null;
        }

        var normalizedVolume = volumeDir.toAbsolutePath().normalize();
        var normalizedTarget = normalizedVolume.resolve(relativeName).normalize();

        if (!normalizedTarget.startsWith(normalizedVolume))
            return null;

        if (!allowVolumeRoot && normalizedTarget.equals(normalizedVolume))
            return null;

        return normalizedTarget;
    }

    private void validateExistingVolumePath(String jobKey, Path volumeDir, Path normalizedTarget, String volumeName, String pathArg) {

        if (Files.isSymbolicLink(volumeDir) || !Files.isDirectory(volumeDir, LinkOption.NOFOLLOW_LINKS)) {
            var errorMsg = String.format(
                    "Job [%s] volume path is not a regular directory: [%s]",
                    jobKey, volumeName);
            log.error(errorMsg);
            throw new EExecutorAccess(errorMsg);
        }

        var normalizedVolume = volumeDir.toAbsolutePath().normalize();
        var deepestExisting = normalizedVolume;

        if (!normalizedTarget.equals(normalizedVolume)) {
            var current = normalizedVolume;
            for (var component : normalizedVolume.relativize(normalizedTarget)) {
                current = current.resolve(component);
                if (Files.isSymbolicLink(current)) {
                    var errorMsg = String.format(
                            "Job [%s] path traverses symbolic link in volume [%s]: [%s]",
                            jobKey, volumeName, pathArg);
                    log.error(errorMsg);
                    throw new EExecutorAccess(errorMsg);
                }
                if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
                    break;
                }
                deepestExisting = current;
            }
        }

        try {
            var realVolume = normalizedVolume.toRealPath();
            var realExisting = deepestExisting.toRealPath();
            if (!realExisting.startsWith(realVolume)) {
                var errorMsg = String.format(
                        "Job [%s] path escapes canonical volume [%s]: [%s]",
                        jobKey, volumeName, pathArg);
                log.error(errorMsg);
                throw new EExecutorAccess(errorMsg);
            }
        }
        catch (IOException e) {
            var errorMsg = String.format(
                    "Job [%s] failed to resolve canonical path in volume [%s]: [%s]",
                    jobKey, volumeName, pathArg);
            log.error(errorMsg, e);
            throw new EExecutorAccess(errorMsg, e);
        }
    }

    private OutputFileResolution resolveSafeOutputFile(Path volumeDir, String fileName) {

        var normalizedFile = resolveVolumePath(volumeDir, fileName, false);
        if (normalizedFile == null)
            return OutputFileResolution.unsafe();

        if (Files.isSymbolicLink(volumeDir))
            return OutputFileResolution.unsafe();

        if (!Files.exists(volumeDir, LinkOption.NOFOLLOW_LINKS))
            return OutputFileResolution.notFound();

        if (!Files.isDirectory(volumeDir, LinkOption.NOFOLLOW_LINKS))
            return OutputFileResolution.unsafe();

        var normalizedVolume = volumeDir.toAbsolutePath().normalize();

        var current = normalizedVolume;
        for (var component : normalizedVolume.relativize(normalizedFile)) {
            current = current.resolve(component);
            if (Files.isSymbolicLink(current))
                return OutputFileResolution.unsafe();
            if (!Files.exists(current, LinkOption.NOFOLLOW_LINKS))
                return OutputFileResolution.notFound();
        }

        if (!Files.isRegularFile(normalizedFile, LinkOption.NOFOLLOW_LINKS))
            return OutputFileResolution.unsafe();

        try {
            var realVolume = normalizedVolume.toRealPath();
            var realFile = normalizedFile.toRealPath();
            if (!realFile.startsWith(realVolume) || realFile.equals(realVolume))
                return OutputFileResolution.unsafe();
        }
        catch (IOException e) {
            log.warn("Failed to resolve canonical path for output file [{}]: {}", fileName, e.getMessage());
            return OutputFileResolution.unsafe();
        }

        return OutputFileResolution.ok(normalizedFile);
    }

    private String lookupBatchUser() {

        var processUser = System.getProperty(PROCESS_USERNAME_PROPERTY);

        if (processUser == null || processUser.isBlank()) {
            log.warn("Local executor batch user could not be determined: Process property [{}] is not set", PROCESS_USERNAME_PROPERTY);
            return null;
        }

        return processUser;
    }

    private LocalBatchState validState(LocalBatchState jobState) {

        if (jobState == null)
            throw new EUnexpected();

        return jobState;
    }



    private void fixSandboxPermissions(Path batchDir) {

        try {

            log.info("Sandbox directory [{}] has the wrong owner, attempting to fix...", batchDir.getFileName());

            var fs = FileSystems.getDefault();
            var userLookup = fs.getUserPrincipalLookupService();
            var batchUserPrincipal = userLookup.lookupPrincipalByName(batchUser);

            Files.setOwner(batchDir, batchUserPrincipal);

            log.info("Sandbox directory [{}] permissions have been repaired", batchDir.getFileName());
        }
        catch (IOException | UnsupportedOperationException e) {

            log.warn("Sandbox directory [{}] permissions could not be repaired: {}",
                    batchDir.getFileName(), e.getMessage(), e);
        }
    }

    private String decodeLaunchArg(String jobKey, LaunchArg arg, LocalBatchState batchState) {

        switch (arg.getArgType()) {

            case STRING:
                return arg.getStringArg();

            case PATH:

                var batchDir = Path.of(batchState.getBatchDir());
                var volume = arg.getPathVolume();

                if (!batchState.getVolumes().contains(volume)) {
                    var errorMsg = String.format("Requested volume does not exist: [%s]", volume);
                    log.error(errorMsg);
                    throw new ETracInternal(errorMsg);
                }

                var volumeDir = batchDir.resolve(volume);
                var resolved = resolveVolumePath(volumeDir, arg.getPathArg(), true);

                if (resolved == null) {
                    var errorMsg = String.format(
                            "Requested launch arg path escapes volume [%s]: [%s]",
                            volume, arg.getPathArg());
                    log.error(errorMsg);
                    throw new EExecutorValidation(errorMsg);
                }

                validateExistingVolumePath(jobKey, volumeDir, resolved, volume, arg.getPathArg());

                return resolved.toString();

            default:

                throw new EUnexpected();  // TODO
        }
    }

    private void logBatchStart(String jobKey, ProcessBuilder processBuilder, Process process) {

        log.info("Starting batch process [{}]", jobKey);
        log.info("Command: [{}]", String.join(" ", processBuilder.command()));
        log.info("Working dir: [{}]", processBuilder.directory());
        log.info("User: [{}]", process.info().user().orElse("unknown"));
        log.info("PID: [{}]", process.pid());
    }

    private void logBatchComplete(String jobKey, Process process) {

        if (completionLog.contains(process.pid()))
            return;

        var procInfo = process.info();

        var succeededOrFailed = process.exitValue() == 0 ? "succeeded" : "failed";

        log.info("Batch process {}: [{}]", succeededOrFailed, jobKey);
        log.info("Exit code: [{}]", process.exitValue());
        log.info("CPU time: [{}]", procInfo.totalCpuDuration().orElse(Duration.ZERO));

        completionLog.add(process.pid());
    }
}
