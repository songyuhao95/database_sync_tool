# Shared path helpers for PowerShell 5.1 compatibility.
# [IO.Path]::GetRelativePath is .NET Core 2.1+ only, so Windows PowerShell 5.1 needs this fallback.
function Get-RepoRelativePath([string]$Base, [string]$Path) {
    $root = [IO.Path]::GetFullPath($Base).TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar)
    $full = [IO.Path]::GetFullPath($Path)
    if ($full.Equals($root, [StringComparison]::OrdinalIgnoreCase)) {
        return ''
    }
    $prefix = $root + [IO.Path]::DirectorySeparatorChar
    if (-not $full.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Path '$full' is outside the workspace root '$root'."
    }
    return $full.Substring($prefix.Length)
}
