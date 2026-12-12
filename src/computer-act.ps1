param([string]$B64)
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Windows.Forms
$src = @'
using System;
using System.Runtime.InteropServices;

public class CuAct {
  [StructLayout(LayoutKind.Sequential)] public struct POINT { public int X; public int Y; }
  [DllImport("user32.dll")] public static extern bool GetCursorPos(out POINT p);
  [DllImport("user32.dll")] public static extern bool SetCursorPos(int x, int y);
  [DllImport("user32.dll")] public static extern void mouse_event(uint f, int dx, int dy, uint d, UIntPtr e);
  [DllImport("user32.dll")] public static extern void keybd_event(byte vk, byte scan, uint f, UIntPtr e);
  [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();

  [StructLayout(LayoutKind.Sequential)]
  public struct KEYBDINPUT { public ushort wVk; public ushort wScan; public uint dwFlags; public uint time; public IntPtr dwExtraInfo; }
  [StructLayout(LayoutKind.Sequential)]
  public struct MOUSEINPUT { public int dx; public int dy; public uint mouseData; public uint dwFlags; public uint time; public IntPtr dwExtraInfo; }
  [StructLayout(LayoutKind.Sequential)]
  public struct HARDWAREINPUT { public uint uMsg; public ushort wParamL; public ushort wParamH; }
  [StructLayout(LayoutKind.Explicit)]
  public struct IU { [FieldOffset(0)] public MOUSEINPUT mi; [FieldOffset(0)] public KEYBDINPUT ki; [FieldOffset(0)] public HARDWAREINPUT hi; }
  [StructLayout(LayoutKind.Sequential)]
  public struct INPUT { public uint type; public IU u; }
  [DllImport("user32.dll", SetLastError = true)] public static extern uint SendInput(uint n, INPUT[] p, int cb);

  const uint LEFTDOWN = 0x0002, LEFTUP = 0x0004, RIGHTDOWN = 0x0008, RIGHTUP = 0x0010,
             MIDDLEDOWN = 0x0020, MIDDLEUP = 0x0040, WHEEL = 0x0800, KEYUP = 0x0002, UNICODE = 0x0004;

  public static void Move(int x, int y) { SetCursorPos(x, y); }

  public static void Click(int x, int y, string button, int count) {
    SetCursorPos(x, y);
    System.Threading.Thread.Sleep(40);
    uint down = LEFTDOWN, up = LEFTUP;
    if (button == "right") { down = RIGHTDOWN; up = RIGHTUP; }
    else if (button == "middle") { down = MIDDLEDOWN; up = MIDDLEUP; }
    for (int i = 0; i < count; i++) {
      mouse_event(down, 0, 0, 0, UIntPtr.Zero);
      System.Threading.Thread.Sleep(35);
      mouse_event(up, 0, 0, 0, UIntPtr.Zero);
      if (i + 1 < count) System.Threading.Thread.Sleep(90);
    }
  }

  public static void Drag(int x1, int y1, int x2, int y2, int steps) {
    if (steps < 2) steps = 2;
    SetCursorPos(x1, y1);
    System.Threading.Thread.Sleep(80);
    mouse_event(LEFTDOWN, 0, 0, 0, UIntPtr.Zero);
    System.Threading.Thread.Sleep(80);
    for (int i = 1; i <= steps; i++) {
      int x = x1 + (int)((long)(x2 - x1) * i / steps);
      int y = y1 + (int)((long)(y2 - y1) * i / steps);
      SetCursorPos(x, y);
      System.Threading.Thread.Sleep(25);
    }
    System.Threading.Thread.Sleep(80);
    mouse_event(LEFTUP, 0, 0, 0, UIntPtr.Zero);
  }

  public static void Scroll(int x, int y, int delta) {
    if (x >= 0 && y >= 0) { SetCursorPos(x, y); System.Threading.Thread.Sleep(40); }
    mouse_event(WHEEL, 0, 0, (uint)delta, UIntPtr.Zero);
  }

  public static void KeyCombo(ushort[] mods, ushort key) {
    if (mods != null) foreach (ushort m in mods) keybd_event((byte)m, 0, 0, UIntPtr.Zero);
    keybd_event((byte)key, 0, 0, UIntPtr.Zero);
    System.Threading.Thread.Sleep(25);
    keybd_event((byte)key, 0, KEYUP, UIntPtr.Zero);
    if (mods != null) for (int i = mods.Length - 1; i >= 0; i--) keybd_event((byte)mods[i], 0, KEYUP, UIntPtr.Zero);
  }

  public static void TypeText(string s) {
    if (s == null) return;
    int size = Marshal.SizeOf(typeof(INPUT));
    foreach (char ch in s) {
      if (ch == '\r') continue;
      if (ch == '\n') { KeyCombo(new ushort[0], 0x0d); System.Threading.Thread.Sleep(30); continue; }
      INPUT[] a = new INPUT[2];
      a[0].type = 1;
      a[0].u.ki.wVk = 0;
      a[0].u.ki.wScan = (ushort)ch;
      a[0].u.ki.dwFlags = UNICODE;
      a[0].u.ki.time = 0;
      a[0].u.ki.dwExtraInfo = IntPtr.Zero;
      a[1] = a[0];
      a[1].u.ki.dwFlags = UNICODE | KEYUP;
      SendInput(2, a, size);
    }
  }
}
'@
Add-Type -TypeDefinition $src
[void][CuAct]::SetProcessDPIAware()

$req = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($B64)) | ConvertFrom-Json
$out = [ordered]@{ ok = $true }

switch ([string]$req.act) {
  'probe' {
    $b = [System.Windows.Forms.Screen]::PrimaryScreen.Bounds
    $p = New-Object CuAct+POINT
    [void][CuAct]::GetCursorPos([ref]$p)
    $out.screen = @([int]$b.Width, [int]$b.Height)
    $out.cursor = @([int]$p.X, [int]$p.Y)
  }
  'move' { [void][CuAct]::SetCursorPos([int]$req.x, [int]$req.y) }
  'click' { [CuAct]::Click([int]$req.x, [int]$req.y, [string]$req.button, [int]$req.count) }
  'drag' { [CuAct]::Drag([int]$req.x, [int]$req.y, [int]$req.x2, [int]$req.y2, [int]$req.steps) }
  'scroll' { [CuAct]::Scroll([int]$req.x, [int]$req.y, [int]$req.delta) }
  'type' { [CuAct]::TypeText([string]$req.text) }
  'key' {
    $mods = @()
    if ($req.mods -ne $null) { $mods = @($req.mods) }
    $u16 = [uint16[]]($mods | ForEach-Object { [uint16]$_ })
    [CuAct]::KeyCombo($u16, [uint16]$req.key)
  }
  default { $out.ok = $false; $out.error = 'unsupported act: ' + [string]$req.act }
}

$out | ConvertTo-Json -Compress -Depth 4
