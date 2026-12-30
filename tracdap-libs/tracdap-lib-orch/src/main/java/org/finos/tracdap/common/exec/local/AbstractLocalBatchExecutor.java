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

import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import org.finos.tracdap.common.exception.*;
import org.finos.tracdap.common.exec.*;
import org.finos.tracdap.common.metadata.MetadataConstants;
import org.finos.tracdap.config.RuntimeConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;


public abstract class AbstractLocalBatchExecutor implements IBatchExecutor<LocalBatchState> {

    public static final String CONFIG_VENV_PATH = "venvPath";
    public static final String CONFIG_BATCH_DIR = "batchDir";
    public static final String CONFIG_BATCH_PERSIST = "batchPersist";

    public static final String PROCESS_USERNAME_PROPERTY = "user.name";

    protected static final int MAX_OUTPUT_FILE_BYTES = 1024 * 1024;

    protected static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("windows");
    protected static final boolean IS_LINUX =
            System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("linux");

    protected static final String PYTHON_EXE = IS_WINDOWS ? "python.exe" : "python";
    protected static final String VENV_BIN_SUBDIR = IS_WINDOWS ? "Scripts" : "bin";
    protected static final String VENV_ENV_VAR = "VIRTUAL_ENV";

    protected static final Set<PosixFilePermission> PERM_0750 = PosixFilePermissions.fromString("rwxr-x---");
    protected static final Set<PosixFilePermission> PERM_0770 = PosixFilePermissions.fromString("rwxrwx---");
    protected static final Set<PosixFilePermission> PERM_0700 = PosixFilePermissions.fromString("rwx------");
    protected static final Set<PosixFilePermission> PERM_0640 = PosixFilePermissions.fromString("rw-r-----");

    protected static final String BATCH_FAILED_MESSAGE = "Local batch terminated with non-zero exit code [%d]";
    protected static final String BATCH_LOST_MESSAGE = "Local batch process lost (orchestrator restarted)";

    private static final String JOB_DIR_PREFIX = "tracdap_";
    protected static final File NULL_FILE = new File(IS_WINDOWS ? "NUL" : "/dev/null");

    // Do not enable the runtime API for local batches yet (i.e. stick with the current behavior)
    private static final List<Feature> EXECUTOR_FEATURES = List.of(Feature.OUTPUT_VOLUMES);

    private static final Set<String> DEFAULT_ENV_ALLOWLIST = Set.of(
            // POSIX runtime essentials and TLS/proxy config
            "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE", "TZ",
            "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE",
            "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
            "http_proxy", "https_proxy", "no_proxy",
            // Windows runtime essentials
            "SystemRoot", "WINDIR", "TEMP", "TMP", "PATHEXT", "COMSPEC", "LOCALAPPDATA", "USERPROFILE");

    private static final Set<String> DEFAULT_ENV_ALLOWLIST_UPPER = DEFAULT_ENV_ALLOWLIST.stream()
            .map(k -> k.toUpperCase(Locale.ROOT))
            .collect(Collectors.toUnmodifiableSet());

    protected final Logger log;

    protected final Path tracRuntimeVenv;
    protected final Path batchRootDir;
    protected final boolean batchPersist;
    protected final String batchUser;
    protected final boolean posixSupported;

    protected final ConcurrentHashMap<String, BatchProcess> batches = new ConcurrentHashMap<>();
    protected volatile boolean stopping = false;


    protected static class BatchProcess {

        private final Process process;
        private final Path batchDir;
        private final AtomicBoolean completionLogged = new AtomicBoolean(false);

        public BatchProcess(Process process, Path batchDir) {
            this.process = process;
            this.batchDir = batchDir;
        }

        public Process process() {
            return process;
        }

        public Path batchDir() {
            return batchDir;
        }

        public boolean markCompletionLogged() {
            return completionLogged.compareAndSet(false, true);
        }
    }


    protected AbstractLocalBatchExecutor(Properties properties) {
        this(properties, lookupBatchUser());
    }

    protected AbstractLocalBatchExecutor(Properties properties, String batchUser) {
        this(properties, batchUser, null);
    }

    protected AbstractLocalBatchExecutor(Properties properties, String batchUser, Logger logger) {
        this.log = (logger != null) ? logger : LoggerFactory.getLogger(getClass());
        this.tracRuntimeVenv = prepareVenvPath(properties);
        this.batchRootDir = prepareBatchRootDir(properties);
        this.batchPersist = prepareBatchPersist(properties);
        this.batchUser = batchUser;
        this.posixSupported = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
    }

    @Override
    public void start() {
        log.info("Local executor [{}] is starting up...", getClass().getSimpleName());
    }

    @Override
    public void stop() {
        log.info("Local executor [{}] is shutting down...", getClass().getSimpleName());
        stopping = true;
        stopAllBatches();
    }

    @Override
    public boolean hasFeature(Feature feature) {
        return EXECUTOR_FEATURES.contains(feature);
    }

    @Override
    public LocalBatchState createBatch(String jobKey) {

        if (stopping) {
            throw new EExecutorUnavailable("Local executor is shutting down");
        }

        if (jobKey == null || jobKey.isBlank() ||
                jobKey.contains("/") || jobKey.contains("\\") || jobKey.contains("..")) {
            var errorMsg = String.format("Invalid job key for local batch: [%s]", jobKey);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        try {

            var rootDir = (batchRootDir != null)
                    ? batchRootDir
                    : Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize();

            var batchDirName = String.format(
                    "%s%s_%s",
                    JOB_DIR_PREFIX,
                    jobKey.toLowerCase(Locale.ROOT),
                    UUID.randomUUID());

            var batchDir = createDirectoryWithMode(rootDir.resolve(batchDirName), PERM_0750);

            var batchState = new LocalBatchState(batchDir.toString());

            log.info("Job [{}] sandbox directory created: [{}]", jobKey, batchDir);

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

            var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();
            verifyRealDirectory(batchDir, "batch directory");

            var volumeDir = batchDir.resolve(volumeName).normalize();
            if (!volumeDir.startsWith(batchDir) || volumeDir.equals(batchDir)) {
                var errorMsg = String.format("Volume path escapes batch directory: [%s]", volumeName);
                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }

            var volumePerms = permissionsForVolume(volumeType);
            createDirectoryWithMode(volumeDir, volumePerms);

            return batchState.withVolume(volumeName);
        }
        catch (AccessDeniedException e) {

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

            if (!batchState.getVolumes().contains(volumeName)) {
                var errorMsg = String.format("Requested Volume does not exist: [%s]", volumeName);
                log.error(errorMsg);
                throw new ETracInternal(errorMsg);
            }

            if (batches.containsKey(jobKey)) {
                log.error("addFile() called after process was started for job [{}]", jobKey);
                throw new ETracInternal("writeFile() called after process was started");
            }

            var filePath = resolvePathInVolume(batchState, volumeName, fileName, false);

            if (Files.exists(filePath, LinkOption.NOFOLLOW_LINKS)) {
                var attrs = Files.readAttributes(filePath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
                    var errorMsg = String.format("Refusing to write non-regular file [%s] in volume [%s]", fileName, volumeName);
                    log.error(errorMsg);
                    throw new EExecutorValidation(errorMsg);
                }
            }

            Set<OpenOption> openOptions = Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            FileAttribute<?>[] attrs = posixSupported
                    ? new FileAttribute<?>[]{PosixFilePermissions.asFileAttribute(PERM_0640)}
                    : new FileAttribute<?>[0];

            try (SeekableByteChannel channel = Files.newByteChannel(filePath, openOptions, attrs)) {
                var buf = ByteBuffer.wrap(fileContent);
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
            }

            setPosixPermissionsQuietly(filePath, PERM_0640);

            return batchState;
        }
        catch (AccessDeniedException e) {

            var errorMessage = String.format(
                    "Job [%s] failed to write file [%s] in volume [%s]: %s",
                    jobKey, fileName, volumeName, e.getMessage());

            log.error(errorMessage, e);
            throw new EExecutorAccess(errorMessage, e);
        }
        catch (IOException e) {

            var errorMessage = String.format(
                    "Job [%s] failed to write file [%s] in volume [%s]: %s",
                    jobKey, fileName, volumeName, e.getMessage());

            log.error(errorMessage, e);
            throw new EExecutorFailure(errorMessage, e);
        }
    }

    @Override
    public LocalBatchState submitBatch(String jobKey, LocalBatchState jobState, BatchConfig batchConfig) {

        if (stopping) {
            throw new EExecutorUnavailable("Local executor is shutting down");
        }

        var batchState = validState(jobState);

        if (batches.containsKey(jobKey)) {
            var errorMsg = String.format("Batch process already exists for job [%s]", jobKey);
            log.error(errorMsg);
            throw new ETracInternal(errorMsg);
        }

        try {

            var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();
            verifyRealDirectory(batchDir, "batch directory");

            var runtimeCommand = buildRuntimeCommand(batchState, batchConfig);

            var pb = new ProcessBuilder();
            pb.directory(batchDir.toFile());
            pb.redirectInput(ProcessBuilder.Redirect.from(NULL_FILE));

            configureEnvironment(pb, batchConfig);

            if (batchConfig.isRedirectOutput()) {

                var stdOut = decodeLaunchArg(batchConfig.getStdOut(), batchState);
                pb.redirectOutput(Path.of(stdOut).toFile());

                var stdErr = decodeLaunchArg(batchConfig.getStdErr(), batchState);
                pb.redirectError(Path.of(stdErr).toFile());
            }

            var batchProcess = launchProcess(jobKey, batchState, pb, runtimeCommand);

            var previous = batches.putIfAbsent(jobKey, batchProcess);
            if (previous != null) {
                terminateAndCloseQuietly(jobKey, batchProcess);
                throw new ETracInternal(String.format("Batch process already exists for job [%s]", jobKey));
            }

            // Close the race window if stop() ran concurrently during launch
            if (stopping) {
                if (batches.remove(jobKey, batchProcess)) {
                    terminateAndCloseQuietly(jobKey, batchProcess);
                }
                throw new EExecutorUnavailable("Local executor is shutting down");
            }

            logBatchStart(jobKey, pb, batchProcess.process());

            return batchState.withPid(batchProcess.process().pid());
        }
        catch (IOException e) {

            var errorMessage = String.format(
                    "Job [%s] failed to start local batch process: %s",
                    jobKey, e.getMessage());

            log.warn(errorMessage, e);
            throw new EExecutorTemporaryFailure(errorMessage, e);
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
        var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();
        var batch = batches.remove(jobKey);

        try {

            if (batch != null) {
                terminateBatchProcess(jobKey, batch);
            }
            else {
                if (batchState.getPid() != 0L) {
                    log.warn("Process handle not found for job [{}] (pid [{}]), skipping termination",
                            jobKey, batchState.getPid());
                }
                onMissingBatchOnDelete(jobKey, batchDir);
            }

            if (!batchPersist) {
                deleteBatchDirectory(jobKey, batchDir);
            }
            else {
                log.info("Sandbox directory [{}] will be retained", batchDir);
            }
        }
        finally {
            if (batch != null) {
                closeProcessStreams(batch.process());
            }
        }
    }

    @Override
    public BatchStatus getBatchStatus(String jobKey, LocalBatchState jobState) {

        var batchState = validState(jobState);
        var batch = batches.get(jobKey);

        if (batch == null) {
            log.warn("Local batch process not found for job [{}] (pid [{}])", jobKey, batchState.getPid());
            return new BatchStatus(BatchStatusCode.FAILED, BATCH_LOST_MESSAGE);
        }

        var process = batch.process();

        if (process.isAlive()) {
            return new BatchStatus(BatchStatusCode.RUNNING);
        }

        logBatchComplete(jobKey, batch);

        var exitCode = process.exitValue();

        if (exitCode == 0) {
            return new BatchStatus(BatchStatusCode.SUCCEEDED);
        }

        var statusMessage = String.format(BATCH_FAILED_MESSAGE, exitCode);
        return new BatchStatus(BatchStatusCode.FAILED, statusMessage);
    }

    @Override
    public boolean hasOutputFile(String jobKey, LocalBatchState state, String volumeName, String fileName) {

        var batchState = validState(state);

        if (!batchState.getVolumes().contains(volumeName)) {
            var errorMsg = String.format("Volume for output file does not exist: [%s]", volumeName);
            log.error(errorMsg);
            throw new ETracInternal(errorMsg);
        }

        var batch = batches.get(jobKey);

        if (batch == null) {
            log.warn("Process handle not found for job [{}], output file [{}] unavailable", jobKey, fileName);
            return false;
        }

        if (batch.process().isAlive()) {
            log.error("hasOutputFile() called before process is complete for job [{}]", jobKey);
            throw new ETracInternal("readFile() called before process is complete");
        }

        var filePath = resolvePathInVolume(batchState, volumeName, fileName, false);

        if (!Files.exists(filePath, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }

        try {
            var attrs = Files.readAttributes(filePath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
                log.warn("Refusing non-regular output file [{}] for job [{}]", fileName, jobKey);
                return false;
            }
            return true;
        }
        catch (IOException e) {
            log.warn("Failed to inspect output file [{}] for job [{}]: {}", fileName, jobKey, e.getMessage());
            return false;
        }
    }

    @Override
    public byte[] getOutputFile(String jobKey, LocalBatchState state, String volumeName, String fileName) {

        var batchState = validState(state);

        if (!batchState.getVolumes().contains(volumeName)) {
            var errorMsg = String.format("Volume for output file does not exist: [%s]", volumeName);
            log.error(errorMsg);
            throw new ETracInternal(errorMsg);
        }

        var batch = batches.get(jobKey);

        if (batch == null) {
            var message = String.format("Executor read failed for [%s]: batch process handle not found", fileName);
            log.warn(message);
            throw new EExecutorFailure(message);
        }

        if (batch.process().isAlive()) {
            log.error("getOutputFile() called before process is complete for job [{}]", jobKey);
            throw new ETracInternal("getOutputFile() called before process is complete");
        }

        var filePath = resolvePathInVolume(batchState, volumeName, fileName, false);

        try {

            var attrs = Files.readAttributes(filePath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);

            if (attrs.isSymbolicLink() || !attrs.isRegularFile()) {
                var message = String.format("Executor read failed for [%s]: File is not a regular file", fileName);
                log.warn(message);
                throw new EExecutorFailure(message);
            }

            OpenOption[] openOptions = IS_WINDOWS
                    ? new OpenOption[]{StandardOpenOption.READ}
                    : new OpenOption[]{StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS};

            try (SeekableByteChannel channel = Files.newByteChannel(filePath, openOptions)) {

                var fileSize = channel.size();
                var startPos = Math.max(0L, fileSize - MAX_OUTPUT_FILE_BYTES);
                var bytesToRead = (int) (fileSize - startPos);

                if (bytesToRead == 0) {
                    return new byte[0];
                }

                channel.position(startPos);

                var buffer = new byte[bytesToRead];
                var byteBuffer = ByteBuffer.wrap(buffer);

                while (byteBuffer.hasRemaining()) {
                    if (channel.read(byteBuffer) < 0) {
                        break;
                    }
                }

                return byteBuffer.position() == bytesToRead
                        ? buffer
                        : Arrays.copyOf(buffer, byteBuffer.position());
            }
        }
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

    // -----------------------------------------------------------------------------------------------------------------
    // Subclass extension hooks
    // -----------------------------------------------------------------------------------------------------------------

    protected abstract BatchProcess launchProcess(
            String jobKey, LocalBatchState batchState, ProcessBuilder pb, List<String> runtimeCommand)
            throws IOException;

    protected abstract void terminateBatchProcess(String jobKey, BatchProcess batch);

    protected abstract void stopAllBatches();

    protected List<String> tracPythonArgs() {
        return List.of("-m", "tracdap.rt.launch");
    }

    protected boolean isAllowedInheritedEnvVar(String key) {
        if (key == null) {
            return false;
        }
        return IS_WINDOWS
                ? DEFAULT_ENV_ALLOWLIST_UPPER.contains(key.toUpperCase(Locale.ROOT))
                : DEFAULT_ENV_ALLOWLIST.contains(key);
    }

    protected void configureEnvironment(ProcessBuilder pb, BatchConfig batchConfig) {

        var env = pb.environment();
        var inherited = new LinkedHashMap<>(env);
        env.clear();

        for (var entry : inherited.entrySet()) {
            if (isAllowedInheritedEnvVar(entry.getKey())) {
                env.put(entry.getKey(), entry.getValue());
            }
        }

        env.put(VENV_ENV_VAR, tracRuntimeVenv.toString());

        // NOTE on per-job environment variables (batchConfig.getEnvironment()):
        // Isolated executors (LocalCgroupExecutor / LocalSudoExecutor) invoke sudo with env_reset
        // and a fixed env_keep list so orchestrator secrets (e.g. TRAC_SECRET_KEY) can never leak
        // into model processes. Do NOT weaken sudoers env_keep or pass arbitrary env vars on the
        // command line (which would expose them via /proc/cmdline). When user-defined per-job env
        // vars are wired up in the future, deliver them inside job_config.json (0640) and apply
        // them at single-threaded runtime startup before model code runs — that works uniformly
        // across all executors and future runtimes in any language.
        env.putAll(batchConfig.getEnvironment());
    }

    protected void onMissingBatchOnDelete(String jobKey, Path batchDir) {
        // Default no-op; cgroup executors may clean up orphaned cgroups after restart
    }

    protected void onDeleteBatchDirFailed(String jobKey, Path batchDir, IOException error) {
        log.warn("Failed to clean up sandbox directory [{}] for job [{}]: {}",
                batchDir, jobKey, error.getMessage(), error);
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Shared helpers
    // -----------------------------------------------------------------------------------------------------------------

    protected List<String> buildRuntimeCommand(LocalBatchState batchState, BatchConfig batchConfig) {

        var launchCmd = batchConfig.getLaunchCmd();
        var launchArgs = batchConfig.getLaunchArgs();

        var pythonExe = tracRuntimeVenv.resolve(VENV_BIN_SUBDIR).resolve(PYTHON_EXE).toString();
        var decodedArgs = launchArgs.stream()
                .map(arg -> decodeLaunchArg(arg, batchState))
                .collect(Collectors.toList());

        var processArgs = new ArrayList<String>();

        // Override launch command for TRAC to handle execution environment
        if (launchCmd.isTrac()) {
            processArgs.add(pythonExe);
            processArgs.addAll(tracPythonArgs());
        }
        else {
            processArgs.add(launchCmd.command());
            launchCmd.commandArgs().stream()
                    .map(arg -> decodeLaunchArg(arg, batchState))
                    .forEach(processArgs::add);
        }

        processArgs.addAll(decodedArgs);

        if (batchPersist) {
            processArgs.add("--scratch-dir-persist");
        }

        return processArgs;
    }

    protected String decodeLaunchArg(LaunchArg arg, LocalBatchState batchState) {

        switch (arg.getArgType()) {

            case STRING:
                return arg.getStringArg();

            case PATH: {
                var resolved = resolvePathInVolume(batchState, arg.getPathVolume(), arg.getPathArg(), true);
                if (Files.exists(resolved, LinkOption.NOFOLLOW_LINKS)) {
                    try {
                        var attrs = Files.readAttributes(resolved, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                        if (attrs.isSymbolicLink() || attrs.isOther()) {
                            var errorMsg = String.format(
                                    "Launch path [%s] in volume [%s] must not be a symlink or special file",
                                    arg.getPathArg(), arg.getPathVolume());
                            log.error(errorMsg);
                            throw new EExecutorValidation(errorMsg);
                        }
                    }
                    catch (IOException e) {
                        var errorMsg = String.format(
                                "Failed to inspect launch path [%s] in volume [%s]: %s",
                                arg.getPathArg(), arg.getPathVolume(), e.getMessage());
                        log.error(errorMsg, e);
                        throw new EExecutorFailure(errorMsg, e);
                    }
                }
                return resolved.toString();
            }

            default:
                throw new EUnexpected();
        }
    }

    protected Path resolvePathInVolume(
            LocalBatchState batchState, String volumeName, String rawPath, boolean allowVolumeRoot) {

        if (volumeName == null || !batchState.getVolumes().contains(volumeName)) {
            var errorMsg = String.format("Requested volume does not exist: [%s]", volumeName);
            log.error(errorMsg);
            throw new ETracInternal(errorMsg);
        }

        if (rawPath == null || rawPath.isBlank() || rawPath.indexOf('\0') >= 0) {
            var errorMsg = String.format("Invalid path in volume [%s]: [%s]", volumeName, rawPath);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        if (rawPath.startsWith("/") || rawPath.startsWith("\\")) {
            var errorMsg = String.format("Absolute path is not allowed in volume [%s]: [%s]", volumeName, rawPath);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        Path relPath;
        try {
            relPath = Path.of(rawPath);
        }
        catch (InvalidPathException e) {
            var errorMsg = String.format("Invalid path in volume [%s]: [%s]", volumeName, rawPath);
            log.error(errorMsg, e);
            throw new EExecutorValidation(errorMsg, e);
        }

        if (relPath.isAbsolute() || relPath.getRoot() != null) {
            var errorMsg = String.format("Absolute path is not allowed in volume [%s]: [%s]", volumeName, rawPath);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        for (var part : relPath) {
            if ("..".equals(part.toString())) {
                var errorMsg = String.format("Parent traversal is not allowed in volume [%s]: [%s]", volumeName, rawPath);
                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }
        }

        var batchDir = Path.of(batchState.getBatchDir()).toAbsolutePath().normalize();
        var volumeDir = batchDir.resolve(volumeName).normalize();

        if (!volumeDir.startsWith(batchDir) || volumeDir.equals(batchDir)) {
            var errorMsg = String.format("Volume path escapes batch directory: [%s]", volumeName);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        var resolved = volumeDir.resolve(relPath).normalize();

        if (!resolved.startsWith(volumeDir) || (!allowVolumeRoot && resolved.equals(volumeDir))) {
            var errorMsg = String.format("Path escapes volume [%s]: [%s]", volumeName, rawPath);
            log.error(errorMsg);
            throw new EExecutorValidation(errorMsg);
        }

        verifyNoSymlinkAncestors(batchDir, volumeDir, resolved);

        return resolved;
    }

    protected void deleteBatchDirectory(String jobKey, Path batchDir) {

        if (!Files.exists(batchDir, LinkOption.NOFOLLOW_LINKS)) {
            log.debug("Sandbox directory [{}] does not exist, skipping cleanup", batchDir);
            return;
        }

        if (Files.isSymbolicLink(batchDir)) {
            log.warn("Refusing to recursively delete symlink sandbox path [{}] for job [{}]", batchDir, jobKey);
            return;
        }

        if (batchRootDir != null) {
            if (!batchDir.startsWith(batchRootDir) || batchDir.equals(batchRootDir)) {
                log.error("Refusing to delete sandbox directory [{}] outside batchRootDir [{}] for job [{}]",
                        batchDir, batchRootDir, jobKey);
                return;
            }
        }
        else {
            var fileName = batchDir.getFileName();
            if (fileName == null || !fileName.toString().startsWith(JOB_DIR_PREFIX)) {
                log.error("Refusing to delete unexpected sandbox directory [{}] for job [{}]", batchDir, jobKey);
                return;
            }
        }

        log.info("Cleaning up sandbox directory [{}]...", batchDir);

        setPosixPermissionsQuietly(batchDir, PERM_0700);

        try {
            MoreFiles.deleteRecursively(batchDir, RecursiveDeleteOption.ALLOW_INSECURE);
        }
        catch (IOException e) {
            onDeleteBatchDirFailed(jobKey, batchDir, e);
        }
    }

    protected void setPosixPermissionsQuietly(Path path, Set<PosixFilePermission> perms) {
        if (!posixSupported) {
            return;
        }
        try {
            Files.setPosixFilePermissions(path, perms);
        }
        catch (UnsupportedOperationException | IOException e) {
            log.debug("Could not set POSIX permissions on [{}]: {}", path, e.getMessage());
        }
    }

    protected void closeProcessStreams(Process process) {
        closeQuietly(process.getInputStream());
        closeQuietly(process.getOutputStream());
        closeQuietly(process.getErrorStream());
    }

    private void closeQuietly(Closeable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        }
        catch (IOException ignored) {
            // Best-effort FD cleanup
        }
    }

    private void terminateAndCloseQuietly(String jobKey, BatchProcess batchProcess) {
        try {
            terminateBatchProcess(jobKey, batchProcess);
        }
        finally {
            closeProcessStreams(batchProcess.process());
        }
    }

    protected Path createDirectoryWithMode(Path dir, Set<PosixFilePermission> perms) throws IOException {
        if (posixSupported) {
            var created = Files.createDirectory(dir, PosixFilePermissions.asFileAttribute(perms));
            setPosixPermissionsQuietly(created, perms);
            return created;
        }
        return Files.createDirectory(dir);
    }

    private Set<PosixFilePermission> permissionsForVolume(BatchVolumeType volumeType) {
        if (volumeType == null) {
            return PERM_0750;
        }
        switch (volumeType) {
            case CONFIG_VOLUME:
                return PERM_0750;
            case SCRATCH_VOLUME:
                return PERM_0770;
            case OUTPUT_VOLUME:
                return PERM_0700;
            default:
                return PERM_0750;
        }
    }

    private void verifyRealDirectory(Path dir, String label) {
        try {
            var attrs = Files.readAttributes(dir, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (attrs.isSymbolicLink() || !attrs.isDirectory()) {
                var errorMsg = String.format("Expected real directory for %s: [%s]", label, dir);
                log.error(errorMsg);
                throw new EExecutorValidation(errorMsg);
            }
        }
        catch (IOException e) {
            var errorMsg = String.format("Failed to verify %s [%s]: %s", label, dir, e.getMessage());
            log.error(errorMsg, e);
            throw new EExecutorFailure(errorMsg, e);
        }
    }

    private void verifyNoSymlinkAncestors(Path batchDir, Path volumeDir, Path resolved) {
        verifyRealDirectory(batchDir, "batch directory");
        verifyRealDirectory(volumeDir, "volume directory");

        if (resolved.equals(volumeDir)) {
            return;
        }

        var relative = volumeDir.relativize(resolved);
        var current = volumeDir;

        for (int i = 0; i < relative.getNameCount() - 1; i++) {
            current = current.resolve(relative.getName(i));
            if (Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
                try {
                    var attrs = Files.readAttributes(current, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                    if (attrs.isSymbolicLink() || !attrs.isDirectory()) {
                        var errorMsg = String.format("Symlink or non-directory ancestor rejected: [%s]", current);
                        log.error(errorMsg);
                        throw new EExecutorValidation(errorMsg);
                    }
                }
                catch (IOException e) {
                    var errorMsg = String.format("Failed to inspect ancestor path [%s]: %s", current, e.getMessage());
                    log.error(errorMsg, e);
                    throw new EExecutorFailure(errorMsg, e);
                }
            }
        }
    }

    private Path prepareVenvPath(Properties properties) {

        var venvPath = properties.getProperty(CONFIG_VENV_PATH);

        if (venvPath == null) {
            var err = String.format("Local executor config is missing a required property: [%s]", CONFIG_VENV_PATH);
            log.error(err);
            throw new EStartup(err);
        }

        var resolvedVenv = Paths.get(venvPath)
                .toAbsolutePath()
                .normalize();

        if (!Files.exists(resolvedVenv) || !Files.isDirectory(resolvedVenv)) {
            var err = String.format("Local executor venv path is not a valid directory: [%s]", resolvedVenv);
            log.error(err);
            throw new EStartup(err);
        }

        return resolvedVenv;
    }

    private Path prepareBatchRootDir(Properties properties) {

        var batchDir = properties.getProperty(CONFIG_BATCH_DIR);

        if (batchDir == null) {
            return null;
        }

        var resolvedBatchRoot = Paths.get(batchDir)
                .toAbsolutePath()
                .normalize();

        if (!Files.exists(resolvedBatchRoot) || !Files.isDirectory(resolvedBatchRoot) || !Files.isWritable(resolvedBatchRoot)) {
            var err = String.format("Local executor batch dir is not a writable directory: [%s]", resolvedBatchRoot);
            log.error(err);
            throw new EStartup(err);
        }

        return resolvedBatchRoot;
    }

    private boolean prepareBatchPersist(Properties properties) {
        var persist = properties.getProperty(CONFIG_BATCH_PERSIST);
        return persist != null && Boolean.parseBoolean(persist);
    }

    private static String lookupBatchUser() {
        var processUser = System.getProperty(PROCESS_USERNAME_PROPERTY);
        if (processUser == null || processUser.isBlank()) {
            return null;
        }
        return processUser;
    }

    protected LocalBatchState validState(LocalBatchState jobState) {
        if (jobState == null) {
            throw new EUnexpected();
        }
        return jobState;
    }

    protected void logBatchStart(String jobKey, ProcessBuilder processBuilder, Process process) {
        log.info("Starting batch process [{}]", jobKey);
        log.info("Command: [{}]", String.join(" ", processBuilder.command()));
        log.info("Working dir: [{}]", processBuilder.directory());
        log.info("User: [{}]", process.info().user().orElse("unknown"));
        log.info("PID: [{}]", process.pid());
    }

    protected void logBatchComplete(String jobKey, BatchProcess batch) {
        if (!batch.markCompletionLogged()) {
            return;
        }

        var process = batch.process();
        var procInfo = process.info();
        var succeededOrFailed = process.exitValue() == 0 ? "succeeded" : "failed";

        log.info("Batch process {}: [{}]", succeededOrFailed, jobKey);
        log.info("Exit code: [{}]", process.exitValue());
        log.info("CPU time: [{}]", procInfo.totalCpuDuration().orElse(Duration.ZERO));
    }
}
