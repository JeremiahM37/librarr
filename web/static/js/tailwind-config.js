// Design tokens for the "Midnight Library" theme.
//
// The whole UI is built from Tailwind's `slate` (neutrals) and `indigo`
// (brand) utilities, including the markup app.js generates at runtime, so
// re-pointing those two scales re-themes every screen at once.
//   slate  -> a blue-tinted ink scale (900/950 are the page surfaces)
//   indigo -> "iris", a luminous violet. White text on 500/600 is >= 4.5:1.
tailwind.config = {
  darkMode: 'class',
  theme: {
    extend: {
      fontFamily: {
        sans: ['Inter', 'system-ui', 'sans-serif'],
        display: ['"Iowan Old Style"', '"Palatino Linotype"', 'Palatino', 'Georgia', 'serif'],
      },
      colors: {
        slate: {
          50: '#f5f7fc',
          100: '#e8ecf6',
          200: '#cfd6e6',
          300: '#aab3ca',
          400: '#8f9ab6',
          500: '#7885a6',
          600: '#3c4764',
          700: '#283049',
          800: '#1a2136',
          850: '#131a2c',
          900: '#0d1324',
          950: '#070a14',
        },
        indigo: {
          50: '#f1eeff',
          100: '#e4deff',
          200: '#cdc3ff',
          300: '#b3a5ff',
          400: '#9c8aff',
          500: '#8470ff',
          600: '#6d54f5',
          700: '#5a42d6',
          800: '#41319b',
          900: '#2c2370',
          950: '#1a1448',
        },
      },
    },
  },
}
