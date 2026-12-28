"""Cree les fichiers audio de la narration avec une voix francaise de Windows (rien n'est envoye en ligne)."""
import json
import pathlib
import subprocess
import tempfile

ICI = pathlib.Path(__file__).resolve().parent
PS = r'''
param($Texte, $Sortie)
$t = [IO.File]::ReadAllText($Texte, [Text.Encoding]::UTF8)
try {
  Add-Type -AssemblyName System.Runtime.WindowsRuntime
  [void][Windows.Media.SpeechSynthesis.SpeechSynthesizer, Windows.Media.SpeechSynthesis, ContentType=WindowsRuntime]
  $s = New-Object Windows.Media.SpeechSynthesis.SpeechSynthesizer
  $v = [Windows.Media.SpeechSynthesis.SpeechSynthesizer]::AllVoices | Where-Object { $_.Language -like 'fr*' } | Sort-Object { $_.DisplayName -notlike '*Julie*' } | Select-Object -First 1
  if (-not $v) { throw 'aucune voix' }
  $s.Voice = $v
  $m = ([System.WindowsRuntimeSystemExtensions].GetMethods() | Where-Object { $_.Name -eq 'AsTask' -and $_.GetParameters().Count -eq 1 -and $_.GetParameters()[0].ParameterType.Name -eq 'IAsyncOperation`1' })[0]
  $task = $m.MakeGenericMethod([Windows.Media.SpeechSynthesis.SpeechSynthesisStream]).Invoke($null, @($s.SynthesizeTextToStreamAsync($t)))
  $task.Wait(); $flux = [System.IO.WindowsRuntimeStreamExtensions]::AsStreamForRead($task.Result)
  $f = [IO.File]::Create($Sortie); $flux.CopyTo($f); $f.Close(); Write-Output $v.DisplayName
} catch {
  Add-Type -AssemblyName System.Speech
  $s = New-Object System.Speech.Synthesis.SpeechSynthesizer
  $s.SelectVoiceByHints('NotSet', 'NotSet', 0, [Globalization.CultureInfo]'fr-FR')
  $s.SetOutputToWaveFile($Sortie); $s.Speak($t); $s.Dispose(); Write-Output 'System.Speech'
}
'''
(ICI / "audio").mkdir(exist_ok=True)
with tempfile.TemporaryDirectory() as d:
    script = pathlib.Path(d, "v.ps1"); script.write_text(PS, encoding="utf-8-sig")
    for nom, texte in json.loads((ICI / "narration.json").read_text(encoding="utf-8")):
        t = pathlib.Path(d, "t.txt"); t.write_text(texte, encoding="utf-8")
        r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), str(t),
                            str(ICI / "audio" / f"{nom}.wav")], capture_output=True, text=True, errors="replace")
        print(nom, r.stdout.strip(), r.stderr.strip()[:300], flush=True)
