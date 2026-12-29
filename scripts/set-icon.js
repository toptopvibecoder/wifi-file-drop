const path = require('path');
const { rcedit } = require('rcedit');

exports.default = async function afterPack(context) {
  if (context.electronPlatformName !== 'win32') return;
  const exePath = path.join(context.appOutDir, `${context.packager.appInfo.productFilename}.exe`);
  const icoPath = path.join(__dirname, '..', 'public', 'icon.ico');
  console.log(`  • embedding custom icon into ${exePath}`);
  await rcedit(exePath, {
    icon: icoPath,
    'version-string': {
      ProductName: 'Wi-Fi File Drop',
      FileDescription: 'Wi-Fi File Drop',
      CompanyName: 'Wi-Fi File Drop',
      InternalName: 'Wi-Fi File Drop',
      OriginalFilename: 'Wi-Fi File Drop.exe',
    },
  });
};
