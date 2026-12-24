# Not run by the tests: it clones from GitHub. Checked by hand on 2026-12-23.
# #region docs
# Next to your project folder: clone the release and build the client
git clone --depth 1 --branch v0.1.8 https://github.com/egeominotti/xqueue.git
(cd xqueue/sdk/typescript && npm install && npm run build)

# In your project folder: add the client by path
cd my-app
npm install ../xqueue/sdk/typescript
# #endregion
