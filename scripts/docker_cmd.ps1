$dockerBin = "C:\Users\athar\AppData\Local\Programs\DockerDesktop\resources\bin"
if ($env:Path -notlike "*$dockerBin*") {
    $env:Path = "$dockerBin;$env:Path"
}
if ($args.Count -eq 0) {
    docker --version
    docker compose version
} else {
    & $args[0] @($args[1..($args.Count - 1)])
}
