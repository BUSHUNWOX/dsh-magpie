/**
 * dsh-magpie client half: embeds the magpie management panel inside
 * dsh. Three seats, same panel:
 *   - `settings.section` — a "Magpie" page inside dsh Settings;
 *   - `main` + `sidebar.panellist` — a full-page panel with a sidebar
 *     entry, which is also the route DSH Go renders as an in-app web
 *     island (third-party settings sections fall back to "open in web"
 *     there).
 * The panel itself is proxied by the host half under the dsh origin
 * (default `/magpie/`); the host injects `__DSH_MAGPIE__` ({ path })
 * into the boot page. Sign-in is handled server-side by the proxy
 * (webEmbedKey), so no key is ever put in the iframe URL — a `?k=`
 * link plus a browser-kept cookie is exactly what some WebViews and
 * relays drop, leaving the panel stuck on magpie's Sign in page.
 * Hand-written module-loader bundle, no build step.
 */
window.__ModuleLoader__.load({
  id: 'dsh-magpie',
  factory: (require) => {
    var module = { exports: {} }
    var exports = module.exports
    var React = require('react')

    function panelSrc() {
      var cfg = globalThis.__DSH_MAGPIE__ || {}
      // Path only, never a key: the host proxy signs in server-side
      // (or, with webEmbedKey off, magpie shows its Sign in form).
      return String(cfg.path || '/magpie/').replace(/^\/+/, '')
    }

    function MagpieFrame(height) {
      return React.createElement('iframe', {
        src: panelSrc(),
        title: 'Magpie',
        style: {
          width: '100%',
          height: height,
          minHeight: '480px',
          border: '0',
          borderRadius: '12px',
          background: 'transparent',
        },
      })
    }

    function MagpieSection() {
      return MagpieFrame('calc(100dvh - 180px)')
    }

    function MagpiePage() {
      return React.createElement(
        'div',
        { style: { height: '100%', padding: '12px', boxSizing: 'border-box' } },
        MagpieFrame('100%'),
      )
    }

    function MagpieIcon(props) {
      var size = (props && props.size) || 20
      return React.createElement(
        'svg',
        {
          width: size,
          height: size,
          viewBox: '0 0 24 24',
          fill: 'none',
          stroke: 'currentColor',
          strokeWidth: 1.8,
          strokeLinecap: 'round',
          strokeLinejoin: 'round',
          'aria-hidden': true,
        },
        React.createElement('path', { d: 'M4 20c6-1 12-7 14-14l2-2-1 5c-1 6-7 12-13 13l-2-2z' }),
        React.createElement('path', { d: 'M4 20c2-5 6-9 11-11' }),
        React.createElement('circle', { cx: 15.5, cy: 8.5, r: 0.6, fill: 'currentColor' }),
      )
    }

    exports.name = 'magpie-client'
    exports.inject = ['slots']
    exports.apply = function (ctx) {
      ctx.slots.inject('settings.section', function () {
        return ctx.slots.register({
          name: 'settings.section',
          id: 'magpie',
          order: 60,
          label: function () { return 'Magpie' },
        }, MagpieSection)
      })
      ctx.slots.inject('main', function () {
        return ctx.slots.register({
          name: 'main',
          key: 'magpie',
        }, MagpiePage)
      })
      ctx.slots.inject('sidebar.panellist', function () {
        return ctx.slots.register({
          name: 'sidebar.panellist',
          id: 'magpie',
          order: 60,
          label: function () { return 'Magpie' },
        }, MagpieIcon)
      })
    }
    return module.exports
  },
})
