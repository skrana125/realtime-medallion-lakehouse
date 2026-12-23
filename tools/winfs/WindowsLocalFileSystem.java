package devtools;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;

/**
 * Local filesystem for Windows development without hadoop.dll. The stock
 * listStatus calls a native access check; this one uses java.io only.
 */
public class WindowsLocalFileSystem extends LocalFileSystem {
    public WindowsLocalFileSystem() {
        super(new Raw());
    }

    private static final class Raw extends RawLocalFileSystem {
        @Override
        public FileStatus[] listStatus(Path path) throws IOException {
            File file = pathToFile(path);
            if (!file.exists()) {
                throw new FileNotFoundException("File " + path + " does not exist");
            }
            if (!file.isDirectory()) {
                return new FileStatus[] {getFileStatus(path)};
            }
            String[] names = file.list();
            if (names == null) {
                throw new IOException("Cannot list " + path);
            }
            FileStatus[] result = new FileStatus[names.length];
            int count = 0;
            for (String name : names) {
                try {
                    result[count] = getFileStatus(new Path(path, new Path(null, null, name)));
                    count++;
                } catch (FileNotFoundException ignored) {
                    // Removed between list() and stat.
                }
            }
            return java.util.Arrays.copyOf(result, count);
        }
    }
}
