Set sh = CreateObject("WScript.Shell")
scriptDir = CreateObject("Scripting.FileSystemObject").GetParentFolderName(WScript.ScriptFullName)
sh.Run """C:\Users\zhanghuanyu\AppData\Local\Programs\Python\Python313\pythonw.exe"" """ & scriptDir & "\guard.py""", 0, False
