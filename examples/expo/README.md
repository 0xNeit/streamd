# streamd on React Native

An Expo app that reads recent Aptos mainnet block events with `useLogs` and follows new ones with
`useEvents`, over the packages built from this repository. The root README's
[React Native](../../README.md#react-native) section has the setup for your own app and what
happens in the background.

```sh
npm run setup   # build and pack @streamd/core, aptos and react, then install (needs Bun)
npm run ios     # native build and launch on a simulator (needs Xcode and CocoaPods)
```

Run `npm run setup` again after changing a package. The app is outside the Bun workspace because
Expo pins the exact React version its React Native was built with.

If `pod install` fails with `Encoding::CompatibilityError`, set `LANG=en_US.UTF-8` and
`LC_ALL=en_US.UTF-8` and run it again.

`npm run bundle` compiles the Hermes bundle without Xcode. `npm run android` and physical
devices are untested.
