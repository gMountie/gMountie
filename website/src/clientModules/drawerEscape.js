// Close the mobile navigation drawer on Escape (Docusaurus only closes it via
// the × button or the backdrop), returning focus to the menu toggle.
import ExecutionEnvironment from '@docusaurus/ExecutionEnvironment';

if (ExecutionEnvironment.canUseDOM) {
  document.addEventListener('keydown', (event) => {
    if (event.key !== 'Escape') return;
    if (!document.querySelector('.navbar-sidebar--show')) return;
    const close = document.querySelector('.navbar-sidebar__close');
    if (!close) return;
    close.click();
    document.querySelector('.navbar__toggle')?.focus();
  });
}
