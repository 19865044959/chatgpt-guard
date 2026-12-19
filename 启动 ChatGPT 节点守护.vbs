Set sh = CreateObject("WScript.Shell")
Set fso = CreateObject("Scripting.FileSystemObject")
scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)

' 查找 %LOCALAPPDATA%\Programs\Python\PythonXXX\pythonw.exe，取版本号最新的一个
pyRoot = sh.ExpandEnvironmentStrings("%LOCALAPPDATA%") & "\Programs\Python"
pythonw = ""
bestName = ""
If fso.FolderExists(pyRoot) Then
    For Each folder In fso.GetFolder(pyRoot).SubFolders
        If LCase(Left(folder.Name, 6)) = "python" Then
            candidate = folder.Path & "\pythonw.exe"
            If fso.FileExists(candidate) And folder.Name > bestName Then
                bestName = folder.Name
                pythonw = candidate
            End If
        End If
    Next
End If
If pythonw = "" Then pythonw = "pythonw.exe"

sh.Run """" & pythonw & """ """ & scriptDir & "\guard.py""", 0, False
