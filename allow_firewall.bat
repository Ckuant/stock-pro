@echo off
echo Stock-Assistant Pro - 防火墙放行
echo.
powershell -Command "Start-Process cmd -ArgumentList '/c netsh advfirewall firewall add rule name=\"Stock Pro 8000\" dir=in action=allow protocol=TCP localport=8000' -Verb RunAs"
echo.
echo 已请求管理员权限，弹窗点"是"即可。
pause
