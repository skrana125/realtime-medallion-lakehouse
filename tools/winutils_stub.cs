using System;

// Minimal local-development stand-in for Hadoop's winutils.exe on Windows.
// Spark only needs chmod to succeed; NTFS ACLs are left untouched.
class WinUtils
{
    static int Main(string[] args)
    {
        if (args.Length == 0) return 1;
        if (args[0] == "chmod") return 0;
        if (args[0] == "ls")
        {
            string path = args[args.Length - 1];
            string user = Environment.UserName;
            Console.WriteLine("-rwxrwxrwx|1|" + user + "|" + user + "|0|Jan|1|2000|" + path);
            return 0;
        }
        Console.Error.WriteLine("winutils stub: unsupported command " + args[0]);
        return 1;
    }
}
