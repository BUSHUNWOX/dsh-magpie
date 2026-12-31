/**
 * dsh-magpie client half: a "Magpie" page inside dsh Settings that
 * embeds the magpie management panel (proxied by the host half under
 * the dsh origin, default `/magpie/`). Hand-written module-loader
 * bundle, no build step; the host injects `__DSH_MAGPIE__`
 * ({ path, key }) into the boot page so the panel opens signed in.
 */
window.__ModuleLoader__.load({
  id: 'dsh-magpie',
  factory: (require) => {
    var module = { exports: {} }
    var exports = module.exports
    var React = require('react')

    function MagpieSection() {
      var cfg = globalThis.__DSH_MAGPIE__ || {}
      var path = String(cfg.path || '/magpie/').replace(/^\/+/, '')
      var src = path + (cfg.key ? '?k=' + encodeURIComponent(cfg.key) : '')
      return React.createElement('iframe', {
        src: src,
        title: 'Magpie',
        style: {
          width: '100%',
          height: 'calc(100dvh - 180px)',
          minHeight: '480px',
          border: '0',
          borderRadius: '12px',
          background: 'transparent',
        },
      })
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
    }
    return module.exports
  },
})
