import { definePreset } from '@primeuix/themes';
import Aura from '@primeuix/themes/aura';

/**
 * Pure-black dark-mode PrimeVue preset extending Aura (no purple tint).
 * Light mode uses crisp neutral surfaces (#ffffff / #f7f7f7 / #e2e2e2).
 */
export const SilicorePreset = definePreset(Aura, {
  semantic: {
    primary: {
      50: '#ecfdf5',
      100: '#d1fae5',
      200: '#a7f3d0',
      300: '#6ee7b7',
      400: '#34d399',
      500: '#10b981',
      600: '#059669',
      700: '#047857',
      800: '#065f46',
      900: '#064e3b',
      950: '#022c22',
    },
    colorScheme: {
      light: {
        surface: {
          0: '#ffffff',
          50: '#fafafa',
          100: '#f7f7f7',
          200: '#efefef',
          300: '#e2e2e2',
          400: '#bdbdbd',
          500: '#737373',
          600: '#525252',
          700: '#404040',
          800: '#262626',
          900: '#171717',
          950: '#0a0a0a',
        },
        content: {
          background: '#f7f7f7',
          hoverBackground: '#efefef',
          borderColor: '#e2e2e2',
          color: '#0a0a0a',
          hoverColor: '#000000',
        },
      },
      dark: {
        surface: {
          0: '#000000',
          50: '#050505',
          100: '#0a0a0a',
          200: '#111111',
          300: '#141414',
          400: '#1f1f1f',
          500: '#2e2e2e',
          600: '#525252',
          700: '#737373',
          800: '#a3a3a3',
          900: '#e5e5e5',
          950: '#fafafa',
        },
        content: {
          background: '#0a0a0a',
          hoverBackground: '#141414',
          borderColor: '#1f1f1f',
          color: '#f5f5f5',
          hoverColor: '#ffffff',
        },
      },
    },
  },
});
